use std::path::PathBuf;

use clap::Parser;
use scheme_net::{run_headless, HeadlessConfig};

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

fn main() {
    let cli = Cli::parse();
    let cfg = HeadlessConfig {
        script: cli.script,
        tick_hz: cli.tick_hz,
        max_ticks: cli.max_ticks,
        watch: cli.watch,
        real_dt: cli.real_dt,
        log_prefix: "scheme_net".to_string(),
    };

    if let Err(e) = run_headless(cfg) {
        eprintln!("[scheme_net] {e}");
        std::process::exit(1);
    }
}
