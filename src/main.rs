use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use clap::Parser;
use steel::rvals::SteelVal;
use steel::steel_vm::engine::Engine;

use scheme_net::{register_into_engine, NetContext};

#[derive(Parser, Debug)]
#[command(
    name = "scheme_net",
    about = "Headless Steel Scheme runner with Renet networking & entity sync"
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
}

fn resolve_entry(path: &Path) -> Result<PathBuf, String> {
    if path.is_dir() {
        let main = path.join("main.scm");
        if main.is_file() {
            Ok(main)
        } else {
            Err(format!("directory '{}' does not contain main.scm", path.display()))
        }
    } else if path.is_file() {
        Ok(path.to_path_buf())
    } else {
        Err(format!("script path '{}' does not exist", path.display()))
    }
}

fn main() {
    let cli = Cli::parse();
    let entry = match resolve_entry(&cli.script) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("[scheme_net] {e}");
            std::process::exit(1);
        }
    };

    let source = match std::fs::read_to_string(&entry) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("[scheme_net] failed to read '{}': {e}", entry.display());
            std::process::exit(1);
        }
    };

    let ctx = NetContext::new();
    let mut engine = Engine::new();
    if let Err(e) = register_into_engine(&mut engine, &ctx) {
        eprintln!("[scheme_net] failed to register net module: {e}");
        std::process::exit(1);
    }

    if let Err(e) = engine.compile_and_run_raw_program_with_path(source, entry.clone()) {
        eprintln!("[scheme_net] script error: {e}");
        std::process::exit(1);
    }

    // Call optional `(init)`
    if engine.extract_value("init").is_ok() {
        if let Err(e) = engine.call_function_by_name_with_args("init", vec![]) {
            eprintln!("[scheme_net] (init) error: {e}");
            std::process::exit(1);
        }
    }

    // If `(update dt)` is not defined, exit cleanly after top-level execution.
    if engine.extract_value("update").is_err() {
        ctx.close_all();
        return;
    }

    let tick_hz = cli.tick_hz.max(1);
    let tick_dur = Duration::from_secs_f64(1.0 / tick_hz as f64);
    let mut tick: u64 = 0;

    loop {
        let frame_start = Instant::now();
        let dt = tick_dur.as_secs_f64();

        match engine.call_function_by_name_with_args("update", vec![SteelVal::NumV(dt)]) {
            Ok(SteelVal::BoolV(false)) => break,
            Ok(SteelVal::SymbolV(s)) if s.as_str() == "stop" => break,
            Ok(_) => {}
            Err(e) => {
                eprintln!("[scheme_net] (update) error: {e}");
                std::process::exit(1);
            }
        }

        tick += 1;
        if cli.max_ticks > 0 && tick >= cli.max_ticks {
            break;
        }

        let elapsed = frame_start.elapsed();
        if elapsed < tick_dur {
            std::thread::sleep(tick_dur - elapsed);
        }
    }

    ctx.close_all();
}
