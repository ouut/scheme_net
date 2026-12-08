pub use steel;

pub mod bindings;
pub mod codec;
pub mod context;
pub mod module;
pub mod persist;
pub mod protocol;
#[cfg(all(feature = "headless-runner", not(target_arch = "wasm32")))]
pub mod runner;
pub mod sync;

pub use codec::{CustomValueCodec, NetPacked, NetValue};
pub use context::{NetContext, NetEvent, NetMessage, NetStats};
pub use module::{build_net_module, NET_PRELUDE_MODULE, NET_PRELUDE_SCM};
pub use persist::{
    build_persist_module, register_persist_into_engine, NetPersistStore, NET_STATE_MODULE,
};
pub use protocol::{
    default_connection_config, NetChannel, CH_RELIABLE_ORDERED, CH_RELIABLE_UNORDERED,
    CH_SYNC_RELIABLE, CH_SYNC_UNRELIABLE, CH_UNRELIABLE, DEFAULT_PROTOCOL_ID,
};
#[cfg(all(feature = "headless-runner", not(target_arch = "wasm32")))]
pub use runner::{run_headless, run_headless_with_context, HeadlessConfig};
pub use sync::{ClientSyncWorld, ServerSyncWorld, SyncEvent, SyncPacket};

use steel::steel_vm::engine::Engine;

/// Convenience helper: register the `"net"` built-in module and the named
/// `"scheme-net/prelude"` Steel module into an existing Steel `Engine`
/// (works both standalone and inside `scheme_3d` / `scheme_engine`).
///
/// Top-level scripts get all `net-*` functions immediately, and sub-modules can
/// import them via `(require-builtin net)` and `(require "scheme-net/prelude")`.
pub fn register_into_engine(engine: &mut Engine, ctx: &NetContext) -> steel::rvals::Result<()> {
    engine.register_module(build_net_module(ctx));
    engine.register_steel_module(NET_PRELUDE_MODULE.to_string(), NET_PRELUDE_SCM.to_owned());
    engine.compile_and_run_raw_program(
        "(require-builtin net)\n(require \"scheme-net/prelude\")",
    )?;
    Ok(())
}
