use steel::steel_vm::builtin::BuiltInModule;

use crate::bindings;
use crate::context::NetContext;

pub const NET_PRELUDE_MODULE: &str = "scheme-net/prelude";
pub const NET_PRELUDE_SCM: &str = include_str!("../scheme/prelude.scm");

/// Build the `"net"` BuiltInModule for Steel Scheme.
///
/// Register this module into any `steel::steel_vm::engine::Engine` (standalone or inside `scheme_3d`).
pub fn build_net_module(ctx: &NetContext) -> BuiltInModule {
    let mut module = BuiltInModule::new("net");
    bindings::register(&mut module, ctx);
    module
}
