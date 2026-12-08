use std::collections::HashMap;

use steel::rerrs::{ErrorKind, SteelErr};
use steel::rvals::{IntoSteelVal, Result, SteelString, SteelVal};
use steel::steel_vm::builtin::BuiltInModule;
use steel::steel_vm::register_fn::RegisterFn;

use crate::codec::{
    f32_slice_to_steel_vector, steel_to_f32, steel_to_f64, steel_to_key, steel_to_u64, NetPacked,
    NetValue,
};
use crate::context::{NetContext, NetEvent, NetMessage};
use crate::protocol::NetChannel;
use crate::sync::SyncEvent;

fn net_err(msg: String) -> SteelErr {
    SteelErr::new(ErrorKind::Generic, msg)
}

fn sym(s: &str) -> SteelVal {
    SteelVal::SymbolV(SteelString::from(s))
}

fn str_val(s: String) -> SteelVal {
    SteelVal::StringV(SteelString::from(s))
}

fn event_to_steel(ev: NetEvent) -> SteelVal {
    match ev {
        NetEvent::Connected { client_id } => {
            SteelVal::ListV(vec![sym("connected"), SteelVal::IntV(client_id as isize)].into())
        }
        NetEvent::Disconnected { client_id, reason } => SteelVal::ListV(
            vec![
                sym("disconnected"),
                SteelVal::IntV(client_id as isize),
                str_val(reason),
            ]
            .into(),
        ),
    }
}

fn message_to_steel(ctx: &NetContext, msg: NetMessage) -> Result<SteelVal> {
    Ok(SteelVal::ListV(
        vec![
            SteelVal::IntV(msg.sender_id as isize),
            sym(msg.channel.symbol_name()),
            str_val(msg.topic),
            ctx.net_to_steel(msg.payload)?,
        ]
        .into(),
    ))
}

fn pack_math_value(ctx: &NetContext, val: NetValue) -> Result<SteelVal> {
    if let Some(hook) = ctx.custom_codec() {
        if let Some(res) = hook.try_into_steel(&val) {
            return res;
        }
    }
    NetPacked(val).into_steelval()
}

fn sync_event_to_steel(ev: SyncEvent) -> SteelVal {
    match ev {
        SyncEvent::Snapshot => SteelVal::ListV(vec![sym("snapshot")].into()),
        SyncEvent::EntitySpawned(eid) => {
            SteelVal::ListV(vec![sym("spawned"), str_val(eid)].into())
        }
        SyncEvent::AttrUpdated(eid, key) => {
            SteelVal::ListV(vec![sym("updated"), str_val(eid), str_val(key)].into())
        }
        SyncEvent::AttrRemoved(eid, key) => {
            SteelVal::ListV(vec![sym("attr-removed"), str_val(eid), str_val(key)].into())
        }
        SyncEvent::EntityRemoved(eid) => {
            SteelVal::ListV(vec![sym("removed"), str_val(eid)].into())
        }
    }
}

pub fn register(module: &mut BuiltInModule, ctx: &NetContext) {
    // ---- Lifecycle & polling ----
    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-server-start!",
            move |slot: SteelVal, bind_addr: String, max_clients: SteelVal| -> Result<SteelVal> {
                let slot = steel_to_key(&slot)?;
                let max_clients = steel_to_u64(&max_clients)? as usize;
                let handle = ctx
                    .start_server(&slot, &bind_addr, max_clients)
                    .map_err(net_err)?;
                Ok(str_val(handle))
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-client-connect!",
            move |slot: SteelVal, server_addr: String, client_id: SteelVal| -> Result<SteelVal> {
                let slot = steel_to_key(&slot)?;
                let client_id = steel_to_u64(&client_id)?;
                let handle = ctx
                    .connect_client(&slot, &server_addr, client_id)
                    .map_err(net_err)?;
                Ok(str_val(handle))
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-poll!",
            move |slot: SteelVal, dt: SteelVal| -> Result<()> {
                let slot = steel_to_key(&slot)?;
                let dt = steel_to_f64(&dt)?;
                ctx.poll(&slot, dt).map_err(net_err)
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn("net-poll-all!", move |dt: SteelVal| -> Result<()> {
            let dt = steel_to_f64(&dt)?;
            ctx.poll_all(dt).map_err(net_err)
        });
    }

    {
        let ctx = ctx.clone();
        module.register_fn("net-close!", move |slot: SteelVal| -> Result<bool> {
            let slot = steel_to_key(&slot)?;
            Ok(ctx.close(&slot))
        });
    }

    {
        let ctx = ctx.clone();
        module.register_fn("net-close-all!", move || {
            ctx.close_all();
        });
    }

    {
        let ctx = ctx.clone();
        module.register_fn("net-has-slot?", move |slot: SteelVal| -> Result<bool> {
            let slot = steel_to_key(&slot)?;
            Ok(ctx.has_slot(&slot))
        });
    }

    {
        let ctx = ctx.clone();
        module.register_fn("net-connected?", move |slot: SteelVal| -> Result<bool> {
            let slot = steel_to_key(&slot)?;
            ctx.is_connected(&slot).map_err(net_err)
        });
    }

    {
        let ctx = ctx.clone();
        module.register_fn("net-local-addr", move |slot: SteelVal| -> Result<SteelVal> {
            let slot = steel_to_key(&slot)?;
            let addr = ctx.local_addr(&slot).map_err(net_err)?;
            Ok(str_val(addr))
        });
    }

    {
        let ctx = ctx.clone();
        module.register_fn("net-clients", move |slot: SteelVal| -> Result<SteelVal> {
            let slot = steel_to_key(&slot)?;
            let ids = ctx.server_clients(&slot).map_err(net_err)?;
            let list = ids
                .into_iter()
                .map(|id| SteelVal::IntV(id as isize))
                .collect::<Vec<_>>();
            Ok(SteelVal::ListV(list.into()))
        });
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-disconnect!",
            move |slot: SteelVal, client_id: SteelVal| -> Result<()> {
                let slot = steel_to_key(&slot)?;
                let client_id = steel_to_u64(&client_id)?;
                ctx.server_disconnect(&slot, client_id).map_err(net_err)
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn("net-stats", move |slot: SteelVal| -> Result<SteelVal> {
            let slot = steel_to_key(&slot)?;
            let stats = ctx.stats(&slot).map_err(net_err)?;
            #[allow(clippy::mutable_key_type)]
            let mut map: HashMap<SteelVal, SteelVal> = HashMap::new();
            map.insert(sym("is-server"), SteelVal::BoolV(stats.is_server));
            map.insert(sym("connected"), SteelVal::BoolV(stats.connected));
            map.insert(sym("client-count"), SteelVal::IntV(stats.client_count as isize));
            map.insert(sym("rtt-ms"), SteelVal::NumV(stats.rtt_ms));
            map.insert(sym("packet-loss"), SteelVal::NumV(stats.packet_loss));
            map.insert(
                sym("bytes-sent-per-sec"),
                SteelVal::NumV(stats.bytes_sent_per_sec),
            );
            map.insert(
                sym("bytes-received-per-sec"),
                SteelVal::NumV(stats.bytes_received_per_sec),
            );
            map.into_steelval()
        });
    }

    // ---- Events & multi-channel topic messaging ----
    {
        let ctx = ctx.clone();
        module.register_fn("net-events", move |slot: SteelVal| -> Result<SteelVal> {
            let slot = steel_to_key(&slot)?;
            let events = ctx.drain_events(&slot).map_err(net_err)?;
            let list = events.into_iter().map(event_to_steel).collect::<Vec<_>>();
            Ok(SteelVal::ListV(list.into()))
        });
    }

    {
        let ctx = ctx.clone();
        module.register_fn("net-recv", move |slot: SteelVal| -> Result<SteelVal> {
            let slot = steel_to_key(&slot)?;
            let msgs = ctx.drain_messages(&slot).map_err(net_err)?;
            let mut list = Vec::with_capacity(msgs.len());
            for m in msgs {
                list.push(message_to_steel(&ctx, m)?);
            }
            Ok(SteelVal::ListV(list.into()))
        });
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-send!",
            move |slot: SteelVal,
                  client_id: SteelVal,
                  channel: SteelVal,
                  topic: SteelVal,
                  payload: SteelVal|
                  -> Result<()> {
                let slot = steel_to_key(&slot)?;
                let client_id = steel_to_u64(&client_id)?;
                let ch_name = steel_to_key(&channel)?;
                let ch = NetChannel::from_name(&ch_name).map_err(net_err)?;
                let topic = steel_to_key(&topic)?;
                let payload = ctx.steel_to_net(&payload).map_err(net_err)?;
                ctx.server_send(&slot, client_id, ch, &topic, &payload)
                    .map_err(net_err)
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-broadcast!",
            move |slot: SteelVal,
                  channel: SteelVal,
                  topic: SteelVal,
                  payload: SteelVal|
                  -> Result<()> {
                let slot = steel_to_key(&slot)?;
                let ch_name = steel_to_key(&channel)?;
                let ch = NetChannel::from_name(&ch_name).map_err(net_err)?;
                let topic = steel_to_key(&topic)?;
                let payload = ctx.steel_to_net(&payload).map_err(net_err)?;
                ctx.server_broadcast(&slot, ch, &topic, &payload)
                    .map_err(net_err)
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-broadcast-except!",
            move |slot: SteelVal,
                  except_client_id: SteelVal,
                  channel: SteelVal,
                  topic: SteelVal,
                  payload: SteelVal|
                  -> Result<()> {
                let slot = steel_to_key(&slot)?;
                let except_id = steel_to_u64(&except_client_id)?;
                let ch_name = steel_to_key(&channel)?;
                let ch = NetChannel::from_name(&ch_name).map_err(net_err)?;
                let topic = steel_to_key(&topic)?;
                let payload = ctx.steel_to_net(&payload).map_err(net_err)?;
                ctx.server_broadcast_except(&slot, except_id, ch, &topic, &payload)
                    .map_err(net_err)
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-client-send!",
            move |slot: SteelVal,
                  channel: SteelVal,
                  topic: SteelVal,
                  payload: SteelVal|
                  -> Result<()> {
                let slot = steel_to_key(&slot)?;
                let ch_name = steel_to_key(&channel)?;
                let ch = NetChannel::from_name(&ch_name).map_err(net_err)?;
                let topic = steel_to_key(&topic)?;
                let payload = ctx.steel_to_net(&payload).map_err(net_err)?;
                ctx.client_send(&slot, ch, &topic, &payload)
                    .map_err(net_err)
            },
        );
    }

    // ---- Built-in entity attribute replication ----
    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-entity-set!",
            move |slot: SteelVal, eid: SteelVal, key: SteelVal, val: SteelVal| -> Result<()> {
                let slot = steel_to_key(&slot)?;
                let eid = steel_to_key(&eid)?;
                let key = steel_to_key(&key)?;
                let val = ctx.steel_to_net(&val).map_err(net_err)?;
                ctx.entity_set(&slot, eid, key, val, true).map_err(net_err)
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-entity-set-fast!",
            move |slot: SteelVal, eid: SteelVal, key: SteelVal, val: SteelVal| -> Result<()> {
                let slot = steel_to_key(&slot)?;
                let eid = steel_to_key(&eid)?;
                let key = steel_to_key(&key)?;
                let val = ctx.steel_to_net(&val).map_err(net_err)?;
                ctx.entity_set(&slot, eid, key, val, false).map_err(net_err)
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-entity-remove-attr!",
            move |slot: SteelVal, eid: SteelVal, key: SteelVal| -> Result<bool> {
                let slot = steel_to_key(&slot)?;
                let eid = steel_to_key(&eid)?;
                let key = steel_to_key(&key)?;
                ctx.entity_remove_attr(&slot, &eid, &key).map_err(net_err)
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-entity-remove!",
            move |slot: SteelVal, eid: SteelVal| -> Result<bool> {
                let slot = steel_to_key(&slot)?;
                let eid = steel_to_key(&eid)?;
                ctx.entity_remove(&slot, &eid).map_err(net_err)
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-entity-get",
            move |slot: SteelVal, eid: SteelVal, key: SteelVal| -> Result<SteelVal> {
                let slot = steel_to_key(&slot)?;
                let eid = steel_to_key(&eid)?;
                let key = steel_to_key(&key)?;
                match ctx.entity_get(&slot, &eid, &key).map_err(net_err)? {
                    Some(v) => ctx.net_to_steel(v),
                    None => Ok(SteelVal::BoolV(false)),
                }
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-entity-get-or",
            move |slot: SteelVal,
                  eid: SteelVal,
                  key: SteelVal,
                  default: SteelVal|
                  -> Result<SteelVal> {
                let slot = steel_to_key(&slot)?;
                let eid = steel_to_key(&eid)?;
                let key = steel_to_key(&key)?;
                match ctx.entity_get(&slot, &eid, &key).map_err(net_err)? {
                    Some(v) => ctx.net_to_steel(v),
                    None => Ok(default),
                }
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-entity-has?",
            move |slot: SteelVal, eid: SteelVal| -> Result<bool> {
                let slot = steel_to_key(&slot)?;
                let eid = steel_to_key(&eid)?;
                ctx.entity_has(&slot, &eid).map_err(net_err)
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn("net-entities", move |slot: SteelVal| -> Result<SteelVal> {
            let slot = steel_to_key(&slot)?;
            let ids = ctx.entities(&slot).map_err(net_err)?;
            let list = ids.into_iter().map(str_val).collect::<Vec<_>>();
            Ok(SteelVal::ListV(list.into()))
        });
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-entity-attrs",
            move |slot: SteelVal, eid: SteelVal| -> Result<SteelVal> {
                let slot = steel_to_key(&slot)?;
                let eid = steel_to_key(&eid)?;
                match ctx.entity_attrs(&slot, &eid).map_err(net_err)? {
                    Some(attrs) => {
                        #[allow(clippy::mutable_key_type)]
                        let mut map: HashMap<SteelVal, SteelVal> =
                            HashMap::with_capacity(attrs.len());
                        for (k, v) in attrs {
                            map.insert(str_val(k), ctx.net_to_steel(v)?);
                        }
                        map.into_steelval()
                    }
                    None => Ok(SteelVal::BoolV(false)),
                }
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-sync-events",
            move |slot: SteelVal| -> Result<SteelVal> {
                let slot = steel_to_key(&slot)?;
                let events = ctx.drain_sync_events(&slot).map_err(net_err)?;
                let list = events
                    .into_iter()
                    .map(sync_event_to_steel)
                    .collect::<Vec<_>>();
                Ok(SteelVal::ListV(list.into()))
            },
        );
    }

    // ---- Compact math value constructors (interoperable with scheme_3d custom codec) ----
    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-vec2",
            move |x: SteelVal, y: SteelVal| -> Result<SteelVal> {
                pack_math_value(&ctx, NetValue::Vec2([steel_to_f32(&x)?, steel_to_f32(&y)?]))
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-vec3",
            move |x: SteelVal, y: SteelVal, z: SteelVal| -> Result<SteelVal> {
                pack_math_value(
                    &ctx,
                    NetValue::Vec3([steel_to_f32(&x)?, steel_to_f32(&y)?, steel_to_f32(&z)?]),
                )
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-color",
            move |r: SteelVal, g: SteelVal, b: SteelVal, a: SteelVal| -> Result<SteelVal> {
                pack_math_value(
                    &ctx,
                    NetValue::Color([
                        steel_to_f32(&r)?,
                        steel_to_f32(&g)?,
                        steel_to_f32(&b)?,
                        steel_to_f32(&a)?,
                    ]),
                )
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-rect",
            move |x: SteelVal, y: SteelVal, w: SteelVal, h: SteelVal| -> Result<SteelVal> {
                pack_math_value(
                    &ctx,
                    NetValue::Rect([
                        steel_to_f32(&x)?,
                        steel_to_f32(&y)?,
                        steel_to_f32(&w)?,
                        steel_to_f32(&h)?,
                    ]),
                )
            },
        );
    }

    {
        let ctx = ctx.clone();
        module.register_fn("net-unpack", move |val: SteelVal| -> Result<SteelVal> {
            match ctx.steel_to_net(&val).map_err(net_err)? {
                NetValue::Vec2(v) => f32_slice_to_steel_vector(&v),
                NetValue::Vec3(v) => f32_slice_to_steel_vector(&v),
                NetValue::Color(v) => f32_slice_to_steel_vector(&v),
                NetValue::Rect(v) => f32_slice_to_steel_vector(&v),
                other => Err(net_err(format!(
                    "net-unpack expected vec2/vec3/color/rect value, got: {other:?}"
                ))),
            }
        });
    }

    {
        let ctx = ctx.clone();
        module.register_fn(
            "net-packed-kind",
            move |val: SteelVal| -> Result<SteelVal> {
                match ctx.steel_to_net(&val) {
                    Ok(NetValue::Vec2(_)) => Ok(sym("vec2")),
                    Ok(NetValue::Vec3(_)) => Ok(sym("vec3")),
                    Ok(NetValue::Color(_)) => Ok(sym("color")),
                    Ok(NetValue::Rect(_)) => Ok(sym("rect")),
                    _ => Ok(SteelVal::BoolV(false)),
                }
            },
        );
    }

    // Vec2 accessors
    for (name, idx) in [("net-vec2-x", 0usize), ("net-vec2-y", 1)] {
        let ctx = ctx.clone();
        module.register_fn(name, move |val: SteelVal| -> Result<f64> {
            match ctx.steel_to_net(&val).map_err(net_err)? {
                NetValue::Vec2(v) => Ok(v[idx] as f64),
                other => Err(net_err(format!("{name} expected vec2, got: {other:?}"))),
            }
        });
    }

    // Vec3 accessors
    for (name, idx) in [
        ("net-vec3-x", 0usize),
        ("net-vec3-y", 1),
        ("net-vec3-z", 2),
    ] {
        let ctx = ctx.clone();
        module.register_fn(name, move |val: SteelVal| -> Result<f64> {
            match ctx.steel_to_net(&val).map_err(net_err)? {
                NetValue::Vec3(v) => Ok(v[idx] as f64),
                other => Err(net_err(format!("{name} expected vec3, got: {other:?}"))),
            }
        });
    }

    // Color accessors
    for (name, idx) in [
        ("net-color-r", 0usize),
        ("net-color-g", 1),
        ("net-color-b", 2),
        ("net-color-a", 3),
    ] {
        let ctx = ctx.clone();
        module.register_fn(name, move |val: SteelVal| -> Result<f64> {
            match ctx.steel_to_net(&val).map_err(net_err)? {
                NetValue::Color(v) => Ok(v[idx] as f64),
                other => Err(net_err(format!("{name} expected color, got: {other:?}"))),
            }
        });
    }

    // Rect accessors
    for (name, idx) in [
        ("net-rect-x", 0usize),
        ("net-rect-y", 1),
        ("net-rect-w", 2),
        ("net-rect-h", 3),
    ] {
        let ctx = ctx.clone();
        module.register_fn(name, move |val: SteelVal| -> Result<f64> {
            match ctx.steel_to_net(&val).map_err(net_err)? {
                NetValue::Rect(v) => Ok(v[idx] as f64),
                other => Err(net_err(format!("{name} expected rect, got: {other:?}"))),
            }
        });
    }

    // ---- Utility ----
    #[cfg(not(target_arch = "wasm32"))]
    module.register_fn("net-sleep-ms", |ms: SteelVal| -> Result<()> {
        let ms = steel_to_u64(&ms)?;
        std::thread::sleep(std::time::Duration::from_millis(ms));
        Ok(())
    });
}
