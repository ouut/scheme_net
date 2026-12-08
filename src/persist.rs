use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use steel::rerrs::{ErrorKind, SteelErr};
use steel::rvals::{Result, SteelVal};
use steel::steel_vm::builtin::BuiltInModule;
use steel::steel_vm::engine::Engine;
use steel::steel_vm::register_fn::RegisterFn;

use crate::codec::{steel_to_key, NetValue};
use crate::context::NetContext;

pub const NET_STATE_MODULE: &str = "net-state";

/// Lightweight host-owned key-value store for persisting non-replicated headless server
/// state (timers, wave counters, RNG seeds, room state) across hot reloads.
///
/// NOTE: Only registered in standalone headless runner mode so it never conflicts with
/// `scheme_3d`'s own `PersistStore` (`state-get` / `state-set!`).
#[derive(Clone, Default, Debug)]
pub struct NetPersistStore {
    inner: Arc<Mutex<HashMap<String, NetValue>>>,
}

impl NetPersistStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, NetValue>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn get(&self, key: &str) -> Option<NetValue> {
        self.lock().get(key).cloned()
    }

    pub fn set(&self, key: impl Into<String>, val: NetValue) {
        self.lock().insert(key.into(), val);
    }

    pub fn contains(&self, key: &str) -> bool {
        self.lock().contains_key(key)
    }

    pub fn remove(&self, key: &str) -> bool {
        self.lock().remove(key).is_some()
    }

    pub fn clear(&self) {
        self.lock().clear();
    }

    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }
}

/// Build the `"net-state"` BuiltInModule exposing `state-get`, `state-try-get`,
/// `state-set!`, `state-has?`, `state-remove!`, and `state-clear!`.
pub fn build_persist_module(store: &NetPersistStore, ctx: &NetContext) -> BuiltInModule {
    let mut module = BuiltInModule::new(NET_STATE_MODULE);

    {
        let store = store.clone();
        let ctx = ctx.clone();
        module.register_fn(
            "state-get",
            move |key: SteelVal, default: SteelVal| -> Result<SteelVal> {
                let key = steel_to_key(&key)?;
                match store.get(&key) {
                    Some(v) => ctx.net_to_steel(v),
                    None => Ok(default),
                }
            },
        );
    }

    {
        let store = store.clone();
        let ctx = ctx.clone();
        module.register_fn("state-try-get", move |key: SteelVal| -> Result<SteelVal> {
            let key = steel_to_key(&key)?;
            match store.get(&key) {
                Some(v) => ctx.net_to_steel(v),
                None => Ok(SteelVal::BoolV(false)),
            }
        });
    }

    {
        let store = store.clone();
        let ctx = ctx.clone();
        module.register_fn(
            "state-set!",
            move |key: SteelVal, val: SteelVal| -> Result<SteelVal> {
                let key = steel_to_key(&key)?;
                let net_val = ctx
                    .steel_to_net(&val)
                    .map_err(|e| SteelErr::new(ErrorKind::Generic, e))?;
                store.set(key, net_val);
                Ok(val)
            },
        );
    }

    {
        let store = store.clone();
        module.register_fn("state-has?", move |key: SteelVal| -> Result<bool> {
            let key = steel_to_key(&key)?;
            Ok(store.contains(&key))
        });
    }

    {
        let store = store.clone();
        module.register_fn("state-remove!", move |key: SteelVal| -> Result<bool> {
            let key = steel_to_key(&key)?;
            Ok(store.remove(&key))
        });
    }

    {
        let store = store.clone();
        module.register_fn("state-clear!", move || {
            store.clear();
        });
    }

    module
}

/// Register `"net-state"` into a standalone headless `Engine` and bring `state-*` into scope.
pub fn register_persist_into_engine(
    engine: &mut Engine,
    store: &NetPersistStore,
    ctx: &NetContext,
) -> Result<()> {
    engine.register_module(build_persist_module(store, ctx));
    engine.compile_and_run_raw_program("(require-builtin net-state)")?;
    Ok(())
}
