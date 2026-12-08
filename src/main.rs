use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use steel::rvals::SteelVal;
use steel::steel_vm::engine::Engine;

use scheme_net::{
    register_into_engine, register_persist_into_engine, NetContext, NetPersistStore,
};

const WATCH_DEBOUNCE: Duration = Duration::from_millis(80);

#[derive(Parser, Debug)]
#[command(
    name = "scheme_net",
    about = "Headless Steel Scheme authoritative server & runner with Renet networking, hot-reload, and state persistence"
)]
struct Cli {
    /// Path to a `.scm` script file or a directory containing `main.scm`
    script: PathBuf,

    /// Fixed simulation tick rate in Hz when `(update dt)` is defined
    #[arg(long, default_value_t = 60)]
    tick_hz: u32,

    /// Optional maximum number of ticks before exiting (0 = unlimited)
    #[arg(long, default_value_t = 0)]
    max_ticks: u64,

    /// Watch `.scm` files in the script directory and hot-reload without dropping connections
    #[arg(long, default_value_t = false)]
    watch: bool,

    /// Pass actual elapsed frame delta time to `(update dt)` instead of fixed `1 / tick_hz`
    #[arg(long, default_value_t = false)]
    real_dt: bool,
}

fn resolve_entry(path: &Path) -> Result<(PathBuf, PathBuf), String> {
    if path.is_dir() {
        let main = path.join("main.scm");
        if main.is_file() {
            let dir = path
                .canonicalize()
                .unwrap_or_else(|_| path.to_path_buf());
            let entry = main.canonicalize().unwrap_or(main);
            Ok((dir, entry))
        } else {
            Err(format!(
                "directory '{}' does not contain main.scm",
                path.display()
            ))
        }
    } else if path.is_file() {
        let entry = path
            .canonicalize()
            .unwrap_or_else(|_| path.to_path_buf());
        let dir = entry
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        Ok((dir, entry))
    } else {
        Err(format!("script path '{}' does not exist", path.display()))
    }
}

fn build_engine(
    entry_dir: &Path,
    entry_file: &Path,
    ctx: &NetContext,
    persist: &NetPersistStore,
    is_reload: bool,
) -> Result<Engine, String> {
    let source = std::fs::read_to_string(entry_file)
        .map_err(|e| format!("failed to read '{}': {e}", entry_file.display()))?;

    let mut engine = Engine::new();
    engine.add_search_directory(entry_dir.to_path_buf());

    register_into_engine(&mut engine, ctx)
        .map_err(|e| format!("failed to register net module: {e}"))?;
    register_persist_into_engine(&mut engine, persist, ctx)
        .map_err(|e| format!("failed to register net-state module: {e}"))?;

    engine
        .compile_and_run_raw_program_with_path(source, entry_file.to_path_buf())
        .map_err(|e| format!("script error: {e}"))?;

    if is_reload {
        if engine.extract_value("update").is_err() {
            return Err("reloaded script does not define (update dt)".to_string());
        }
        if engine.extract_value("on-reload").is_ok() {
            engine
                .call_function_by_name_with_args("on-reload", vec![])
                .map_err(|e| format!("(on-reload) error: {e}"))?;
        }
    } else if engine.extract_value("init").is_ok() {
        engine
            .call_function_by_name_with_args("init", vec![])
            .map_err(|e| format!("(init) error: {e}"))?;
    }

    Ok(engine)
}

struct ScmWatcher {
    _watcher: RecommendedWatcher,
    rx: Receiver<()>,
    pending_since: Option<Instant>,
}

impl ScmWatcher {
    fn start(dir: &Path) -> Result<Self, String> {
        let (tx, rx) = mpsc::channel::<()>();
        let mut watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
            let Ok(event) = res else {
                return;
            };
            let relevant = matches!(
                event.kind,
                EventKind::Modify(_) | EventKind::Create(_) | EventKind::Remove(_)
            );
            if !relevant {
                return;
            }
            let touches_scm = event
                .paths
                .iter()
                .any(|p| p.extension().and_then(|s| s.to_str()) == Some("scm"));
            if touches_scm {
                let _ = tx.send(());
            }
        })
        .map_err(|e| format!("failed to create file watcher: {e}"))?;

        watcher
            .watch(dir, RecursiveMode::Recursive)
            .map_err(|e| format!("failed to watch '{}': {e}", dir.display()))?;

        Ok(Self {
            _watcher: watcher,
            rx,
            pending_since: None,
        })
    }

    fn poll_ready(&mut self) -> bool {
        let mut saw_event = false;
        while self.rx.try_recv().is_ok() {
            saw_event = true;
        }
        if saw_event {
            self.pending_since = Some(Instant::now());
            return false;
        }
        if let Some(since) = self.pending_since {
            if since.elapsed() >= WATCH_DEBOUNCE {
                self.pending_since = None;
                return true;
            }
        }
        false
    }
}

fn main() {
    let cli = Cli::parse();
    let (entry_dir, entry_file) = match resolve_entry(&cli.script) {
        Ok(pair) => pair,
        Err(e) => {
            eprintln!("[scheme_net] {e}");
            std::process::exit(1);
        }
    };

    let ctx = NetContext::new();
    let persist = NetPersistStore::new();

    let mut engine = match build_engine(&entry_dir, &entry_file, &ctx, &persist, false) {
        Ok(e) => e,
        Err(e) => {
            eprintln!("[scheme_net] {e}");
            std::process::exit(1);
        }
    };

    // If `(update dt)` is not defined, exit cleanly after top-level execution.
    if engine.extract_value("update").is_err() {
        ctx.close_all();
        return;
    }

    let mut watcher = if cli.watch {
        match ScmWatcher::start(&entry_dir) {
            Ok(w) => {
                eprintln!(
                    "[scheme_net] watching '{}' for `.scm` hot-reload",
                    entry_dir.display()
                );
                Some(w)
            }
            Err(e) => {
                eprintln!("[scheme_net] WARN: {e}; continuing without hot-reload");
                None
            }
        }
    } else {
        None
    };

    let running = Arc::new(AtomicBool::new(true));
    {
        let running = running.clone();
        if let Err(e) = ctrlc::set_handler(move || {
            running.store(false, Ordering::SeqCst);
        }) {
            eprintln!("[scheme_net] WARN: failed to install Ctrl+C handler: {e}");
        }
    }

    let tick_hz = cli.tick_hz.max(1);
    let tick_dur = Duration::from_secs_f64(1.0 / tick_hz as f64);
    let warn_threshold = tick_dur * 2;
    let mut tick: u64 = 0;
    let mut last_tick = Instant::now();
    let mut last_update_err: Option<String> = None;

    while running.load(Ordering::SeqCst) {
        let frame_start = Instant::now();
        let actual_dt = frame_start.duration_since(last_tick).as_secs_f64();
        last_tick = frame_start;
        let dt = if cli.real_dt {
            actual_dt.min(0.25)
        } else {
            tick_dur.as_secs_f64()
        };

        // Double-buffered hot-reload: build new Engine while keeping NetContext & NetPersistStore alive.
        if let Some(ref mut w) = watcher {
            if w.poll_ready() {
                match build_engine(&entry_dir, &entry_file, &ctx, &persist, true) {
                    Ok(new_engine) => {
                        engine = new_engine;
                        last_update_err = None;
                        eprintln!("[scheme_net] hot-reloaded '{}'", entry_file.display());
                    }
                    Err(e) => {
                        eprintln!("[scheme_net] hot-reload failed (keeping previous VM alive): {e}");
                    }
                }
            }
        }

        match engine.call_function_by_name_with_args("update", vec![SteelVal::NumV(dt)]) {
            Ok(SteelVal::BoolV(false)) => break,
            Ok(SteelVal::SymbolV(s)) if s.as_str() == "stop" => break,
            Ok(_) => {
                last_update_err = None;
            }
            Err(e) => {
                let msg = e.to_string();
                if cli.watch {
                    if last_update_err.as_deref() != Some(msg.as_str()) {
                        eprintln!("[scheme_net] (update) error: {msg}");
                        last_update_err = Some(msg);
                    }
                    // Keep Renet heartbeats alive so connected clients do not time out
                    // while the developer fixes the script bug and triggers hot-reload.
                    let _ = ctx.poll_all(dt);
                } else {
                    eprintln!("[scheme_net] (update) error: {msg}");
                    ctx.close_all();
                    std::process::exit(1);
                }
            }
        }

        tick += 1;
        if cli.max_ticks > 0 && tick >= cli.max_ticks {
            break;
        }

        let elapsed = frame_start.elapsed();
        if elapsed > warn_threshold {
            eprintln!(
                "[scheme_net] WARN: tick {tick} took {:.1}ms (budget {:.1}ms)",
                elapsed.as_secs_f64() * 1000.0,
                tick_dur.as_secs_f64() * 1000.0
            );
        } else if elapsed < tick_dur {
            std::thread::sleep(tick_dur - elapsed);
        }
    }

    if engine.extract_value("on-shutdown").is_ok() {
        let _ = engine.call_function_by_name_with_args("on-shutdown", vec![]);
    }
    ctx.close_all();
}
