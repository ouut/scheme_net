pub mod bindings;
pub mod codec;
pub mod context;
pub mod module;
pub mod protocol;
pub mod sync;

pub use codec::NetValue;
pub use context::{NetContext, NetEvent, NetMessage, NetStats};
pub use module::{build_net_module, NET_PRELUDE_SCM};
pub use protocol::{
    default_connection_config, NetChannel, CH_RELIABLE_ORDERED, CH_RELIABLE_UNORDERED,
    CH_SYNC_RELIABLE, CH_SYNC_UNRELIABLE, CH_UNRELIABLE, DEFAULT_PROTOCOL_ID,
};
pub use sync::{ClientSyncWorld, ServerSyncWorld, SyncEvent, SyncPacket};

use steel::steel_vm::engine::Engine;

/// Convenience helper: register the `"net"` built-in module and evaluate `NET_PRELUDE_SCM`
/// into an existing Steel `Engine` (works both standalone and inside `scheme_3d`).
pub fn register_into_engine(engine: &mut Engine, ctx: &NetContext) -> steel::rvals::Result<()> {
    engine.register_module(build_net_module(ctx));
    engine.compile_and_run_raw_program(NET_PRELUDE_SCM)?;
    Ok(())
}
