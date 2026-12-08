use std::thread;
use std::time::Duration;

use scheme_net::{register_into_engine, NetChannel, NetContext, NetEvent, NetValue, SyncEvent};
use steel::steel_vm::engine::Engine;

fn pump(ctx: &NetContext, ticks: usize) {
    for _ in 0..ticks {
        ctx.poll_all(0.016).expect("poll_all should succeed");
        thread::sleep(Duration::from_millis(5));
    }
}

fn wait_connected(ctx: &NetContext, slot: &str) {
    for _ in 0..200 {
        ctx.poll_all(0.016).expect("poll_all should succeed");
        if ctx.is_connected(slot).unwrap_or(false) {
            return;
        }
        thread::sleep(Duration::from_millis(5));
    }
    panic!("timed out waiting for client slot '{slot}' to connect");
}

#[test]
fn three_channel_topic_messaging_and_broadcast() {
    let ctx = NetContext::new();
    ctx.start_server("srv", "127.0.0.1:0", 8).unwrap();
    let addr = ctx.local_addr("srv").unwrap();

    ctx.connect_client("c1", &addr, 1).unwrap();
    ctx.connect_client("c2", &addr, 2).unwrap();
    wait_connected(&ctx, "c1");
    wait_connected(&ctx, "c2");
    pump(&ctx, 5);

    // Server should see both Connected events
    let srv_events = ctx.drain_events("srv").unwrap();
    let connected_ids: Vec<u64> = srv_events
        .iter()
        .filter_map(|e| match e {
            NetEvent::Connected { client_id } => Some(*client_id),
            _ => None,
        })
        .collect();
    assert!(connected_ids.contains(&1));
    assert!(connected_ids.contains(&2));

    // Client 1 sends on all 3 channels
    ctx.client_send(
        "c1",
        NetChannel::Reliable,
        "chat",
        &NetValue::String("hello".into()),
    )
    .unwrap();
    ctx.client_send(
        "c1",
        NetChannel::ReliableUnordered,
        "ping",
        &NetValue::Int(42),
    )
    .unwrap();
    ctx.client_send(
        "c1",
        NetChannel::Unreliable,
        "pos",
        &NetValue::Vec(vec![NetValue::Float(1.0), NetValue::Float(2.0)]),
    )
    .unwrap();
    pump(&ctx, 10);

    let srv_msgs = ctx.drain_messages("srv").unwrap();
    assert!(srv_msgs
        .iter()
        .any(|m| m.sender_id == 1 && m.channel == NetChannel::Reliable && m.topic == "chat"));
    assert!(srv_msgs.iter().any(|m| m.sender_id == 1
        && m.channel == NetChannel::ReliableUnordered
        && m.topic == "ping"));

    // Server broadcasts except client 1 -> only client 2 receives it
    ctx.server_broadcast_except(
        "srv",
        1,
        NetChannel::Reliable,
        "notice",
        &NetValue::String("only-c2".into()),
    )
    .unwrap();
    pump(&ctx, 10);

    let c1_msgs = ctx.drain_messages("c1").unwrap();
    let c2_msgs = ctx.drain_messages("c2").unwrap();
    assert!(!c1_msgs.iter().any(|m| m.topic == "notice"));
    assert!(c2_msgs.iter().any(|m| m.topic == "notice"
        && m.payload == NetValue::String("only-c2".into())));

    ctx.close_all();
}

#[test]
fn entity_dirty_sync_and_late_joiner_snapshot() {
    let ctx = NetContext::new();
    ctx.start_server("srv", "127.0.0.1:0", 8).unwrap();
    let addr = ctx.local_addr("srv").unwrap();

    // Populate server state before any client connects
    ctx.entity_set(
        "srv",
        "npc-1".into(),
        "name".into(),
        NetValue::String("Goblin".into()),
        true,
    )
    .unwrap();
    ctx.entity_set("srv", "npc-1".into(), "hp".into(), NetValue::Int(100), true)
        .unwrap();

    // Client 1 joins -> receives full snapshot
    ctx.connect_client("c1", &addr, 10).unwrap();
    wait_connected(&ctx, "c1");
    pump(&ctx, 10);

    assert_eq!(
        ctx.entity_get("c1", "npc-1", "hp").unwrap(),
        Some(NetValue::Int(100))
    );
    let c1_sync_events = ctx.drain_sync_events("c1").unwrap();
    assert!(c1_sync_events.contains(&SyncEvent::Snapshot));

    // Server mutates hp (reliable) and pos (unreliable/fast)
    ctx.entity_set("srv", "npc-1".into(), "hp".into(), NetValue::Int(75), true)
        .unwrap();
    ctx.entity_set(
        "srv",
        "npc-1".into(),
        "pos".into(),
        NetValue::Vec(vec![NetValue::Float(3.5), NetValue::Float(4.5)]),
        false,
    )
    .unwrap();
    pump(&ctx, 10);

    assert_eq!(
        ctx.entity_get("c1", "npc-1", "hp").unwrap(),
        Some(NetValue::Int(75))
    );
    assert_eq!(
        ctx.entity_get("c1", "npc-1", "pos").unwrap(),
        Some(NetValue::Vec(vec![
            NetValue::Float(3.5),
            NetValue::Float(4.5)
        ]))
    );

    // Late-joining client 2 should automatically get latest full snapshot (hp=75)
    ctx.connect_client("c2", &addr, 20).unwrap();
    wait_connected(&ctx, "c2");
    pump(&ctx, 10);

    assert_eq!(
        ctx.entity_get("c2", "npc-1", "hp").unwrap(),
        Some(NetValue::Int(75))
    );

    // Remove single attr and then remove entity
    ctx.entity_remove_attr("srv", "npc-1", "name").unwrap();
    pump(&ctx, 10);
    assert_eq!(ctx.entity_get("c1", "npc-1", "name").unwrap(), None);

    ctx.entity_remove("srv", "npc-1").unwrap();
    pump(&ctx, 10);
    assert!(!ctx.entity_has("c1", "npc-1").unwrap());
    assert!(!ctx.entity_has("c2", "npc-1").unwrap());

    ctx.close_all();
}

#[test]
fn hot_reload_reuses_slots_without_disconnecting() {
    // Simulates scheme_3d's double-buffered hot-reload:
    // VM 1 starts server & client; VM 2 is created from scratch with the same NetContext
    // and re-runs the same startup script. Connections must remain alive with no port conflict.
    let ctx = NetContext::new();

    // VM 1
    {
        let mut vm1 = Engine::new();
        register_into_engine(&mut vm1, &ctx).unwrap();
        vm1.compile_and_run_raw_program(
            r#"
            (define srv (net-server-start! "srv" "127.0.0.1:0" 8))
            (define addr (net-local-addr srv))
            (define cli (net-client-connect! "cli" addr 7))
            (let loop ([i 0])
              (when (and (< i 200) (not (net-connected? cli)))
                (net-poll-all! 0.016)
                (net-sleep-ms 5)
                (loop (+ i 1))))
            (net-entity-set! srv "hero" "score" 99)
            (net-poll-all! 0.016)
            "#,
        )
        .unwrap();
    } // VM 1 is dropped here!

    assert!(ctx.is_connected("cli").unwrap());
    let addr = ctx.local_addr("srv").unwrap();

    // VM 2 (fresh VM, same NetContext)
    {
        let mut vm2 = Engine::new();
        register_into_engine(&mut vm2, &ctx).unwrap();
        let script = format!(
            r#"
            ;; Re-calling start/connect with same slot & addr is idempotent (no EADDRINUSE, no disconnect)
            (define srv (net-server-start! "srv" "127.0.0.1:0" 8))
            (define cli (net-client-connect! "cli" "{addr}" 7))
            (let loop ([i 0])
              (when (< i 10)
                (net-poll-all! 0.016)
                (net-sleep-ms 5)
                (loop (+ i 1))))
            (when (not (net-connected? cli))
              (error! "client disconnected across hot reload!"))
            (when (not (equal? (net-entity-get cli "hero" "score") 99))
              (error! "replicated state lost across hot reload!"))
            "#
        );
        vm2.compile_and_run_raw_program(script).unwrap();
    }

    ctx.close_all();
}

#[test]
fn scheme_loopback_demo_runs_headless() {
    let ctx = NetContext::new();
    let mut engine = Engine::new();
    register_into_engine(&mut engine, &ctx).unwrap();
    let script = include_str!("../examples/loopback_demo/main.scm");
    engine
        .compile_and_run_raw_program(script)
        .expect("loopback_demo/main.scm should pass all assertions");
}

fn run_example_script(name: &str, script: &'static str) {
    let ctx = NetContext::new();
    let mut engine = Engine::new();
    register_into_engine(&mut engine, &ctx).unwrap();
    engine
        .compile_and_run_raw_program(script)
        .unwrap_or_else(|e| panic!("example '{name}' failed: {e}"));
    ctx.close_all();
}

#[test]
fn example_01_channels_and_broadcast() {
    run_example_script(
        "01_channels_and_broadcast",
        include_str!("../examples/01_channels_and_broadcast/main.scm"),
    );
}

#[test]
fn example_02_codec_types_roundtrip() {
    run_example_script(
        "02_codec_types_roundtrip",
        include_str!("../examples/02_codec_types_roundtrip/main.scm"),
    );
}

#[test]
fn example_03_entity_sync_full_lifecycle() {
    run_example_script(
        "03_entity_sync_full_lifecycle",
        include_str!("../examples/03_entity_sync_full_lifecycle/main.scm"),
    );
}

#[test]
fn example_04_kick_disconnect_and_stats() {
    run_example_script(
        "04_kick_disconnect_and_stats",
        include_str!("../examples/04_kick_disconnect_and_stats/main.scm"),
    );
}

#[test]
fn example_05_idempotent_slots_and_hot_reload() {
    run_example_script(
        "05_idempotent_slots_and_hot_reload",
        include_str!("../examples/05_idempotent_slots_and_hot_reload/main.scm"),
    );
}

#[test]
fn example_06_rpc_request_response() {
    run_example_script(
        "06_rpc_request_response",
        include_str!("../examples/06_rpc_request_response/main.scm"),
    );
}

#[test]
fn example_07_multiplayer_arena_sim() {
    use steel::rvals::SteelVal;

    let ctx = NetContext::new();
    let mut engine = Engine::new();
    register_into_engine(&mut engine, &ctx).unwrap();
    engine
        .compile_and_run_raw_program(include_str!(
            "../examples/07_multiplayer_arena_sim/main.scm"
        ))
        .expect("07_multiplayer_arena_sim failed to load");
    engine
        .call_function_by_name_with_args("init", vec![])
        .expect("init failed");

    let mut stopped = false;
    for _ in 0..120 {
        let res = engine
            .call_function_by_name_with_args("update", vec![SteelVal::NumV(1.0 / 60.0)])
            .expect("update failed");
        if matches!(res, SteelVal::SymbolV(ref s) if s.as_str() == "stop")
            || matches!(res, SteelVal::BoolV(false))
        {
            stopped = true;
            break;
        }
        thread::sleep(Duration::from_millis(5));
    }
    ctx.close_all();
    assert!(stopped, "07_multiplayer_arena_sim should stop cleanly");
}

#[test]
fn custom_value_codec_interops_with_headless_server() {
    use std::sync::Arc;
    use scheme_net::CustomValueCodec;
    use steel::rvals::{AsRefSteelVal, Custom, IntoSteelVal, SteelVal};
    use steel::steel_vm::builtin::BuiltInModule;
    use steel::steel_vm::register_fn::RegisterFn;

    #[derive(Clone, Debug, PartialEq)]
    struct MockVec3(f32, f32, f32);
    impl Custom for MockVec3 {}

    #[derive(Clone, Debug, PartialEq)]
    struct MockColor(f32, f32, f32, f32);
    impl Custom for MockColor {}

    struct MockEngineCodec;
    impl CustomValueCodec for MockEngineCodec {
        fn try_from_steel(&self, val: &SteelVal) -> Option<Result<NetValue, String>> {
            if let Ok(v) = MockVec3::as_ref(val) {
                return Some(Ok(NetValue::Vec3([v.0, v.1, v.2])));
            }
            if let Ok(c) = MockColor::as_ref(val) {
                return Some(Ok(NetValue::Color([c.0, c.1, c.2, c.3])));
            }
            None
        }

        fn try_into_steel(&self, val: &NetValue) -> Option<steel::rvals::Result<SteelVal>> {
            match val {
                NetValue::Vec3([x, y, z]) => Some(MockVec3(*x, *y, *z).into_steelval()),
                NetValue::Color([r, g, b, a]) => Some(MockColor(*r, *g, *b, *a).into_steelval()),
                _ => None,
            }
        }
    }

    // Headless server context (NO custom codec)
    let srv_ctx = NetContext::new();
    srv_ctx.start_server("srv", "127.0.0.1:0", 8).unwrap();
    let addr = srv_ctx.local_addr("srv").unwrap();

    // Graphical client context (WITH MockEngineCodec, simulating scheme_3d)
    let cli_ctx = NetContext::new().with_custom_codec(Arc::new(MockEngineCodec));
    cli_ctx.connect_client("cli", &addr, 1).unwrap();

    for _ in 0..200 {
        srv_ctx.poll_all(0.016).unwrap();
        cli_ctx.poll_all(0.016).unwrap();
        if cli_ctx.is_connected("cli").unwrap() {
            break;
        }
        thread::sleep(Duration::from_millis(5));
    }
    assert!(cli_ctx.is_connected("cli").unwrap());

    // Build graphical client VM with mock vec3/color bindings
    let mut cli_vm = Engine::new();
    register_into_engine(&mut cli_vm, &cli_ctx).unwrap();
    let mut gfx_mod = BuiltInModule::new("mock-gfx");
    gfx_mod.register_fn("mock-vec3", |x: f64, y: f64, z: f64| {
        MockVec3(x as f32, y as f32, z as f32)
    });
    gfx_mod.register_fn("mock-vec3-x", |v: &MockVec3| v.0 as f64);
    gfx_mod.register_fn("mock-vec3-y", |v: &MockVec3| v.1 as f64);
    gfx_mod.register_fn("mock-vec3-z", |v: &MockVec3| v.2 as f64);
    gfx_mod.register_fn("mock-color", |r: f64, g: f64, b: f64, a: f64| {
        MockColor(r as f32, g as f32, b as f32, a as f32)
    });
    cli_vm.register_module(gfx_mod);
    cli_vm
        .compile_and_run_raw_program(
            r#"
            (require-builtin mock-gfx)
            ;; Client sends nested custom types directly
            (net-client-send! "cli" 'reliable "spawn"
                              (hash 'pos (mock-vec3 1.5 -2.0 3.25)
                                    'col (mock-color 1.0 0.5 0.25 1.0)))
            "#,
        )
        .unwrap();

    // Build headless server VM (no graphics bindings, no custom codec)
    let mut srv_vm = Engine::new();
    register_into_engine(&mut srv_vm, &srv_ctx).unwrap();

    for _ in 0..15 {
        cli_ctx.poll_all(0.016).unwrap();
        srv_ctx.poll_all(0.016).unwrap();
        thread::sleep(Duration::from_millis(5));
    }

    // Headless server receives client's MockVec3/MockColor as NetPacked (preserving TAG_VEC3/TAG_COLOR),
    // inspects components via accessors & net-unpack, and forwards `pos` & `col` untouched!
    srv_vm
        .compile_and_run_raw_program(
            r#"
            (define msgs (net-recv "srv"))
            (when (not (= (length msgs) 1))
              (error! "expected 1 spawn message on headless server"))
            (define payload (net-msg-payload (car msgs)))
            (define pos (hash-get payload 'pos))
            (define col (hash-get payload 'col))

            ;; Verify kind, component accessors, net-unpack, and equality_hint
            (when (not (equal? (net-packed-kind pos) 'vec3)) (error! "pos kind should be 'vec3"))
            (when (not (equal? (net-packed-kind col) 'color)) (error! "col kind should be 'color"))
            (when (not (= (net-vec3-x pos) 1.5)) (error! "pos.x mismatch"))
            (when (not (= (net-vec3-y pos) -2.0)) (error! "pos.y mismatch"))
            (when (not (= (net-vec3-z pos) 3.25)) (error! "pos.z mismatch"))
            (when (not (= (net-color-g col) 0.5)) (error! "col.g mismatch"))
            (when (not (equal? pos (net-vec3 1.5 -2.0 3.25))) (error! "NetPacked equality_hint failed"))
            (define unpacked-col (net-unpack col))
            (when (not (= (vector-ref unpacked-col 2) 0.25)) (error! "unpacked col.b mismatch"))

            ;; Forward `pos` directly without repacking — must keep TAG_VEC3 on the wire!
            (net-entity-set-fast! "srv" "hero" "pos" pos)
            ;; Also write a server-constructed compact vec3
            (net-entity-set-fast! "srv" "hero" "target" (net-vec3 9.0 8.0 7.0))
            "#,
        )
        .unwrap();

    for _ in 0..15 {
        srv_ctx.poll_all(0.016).unwrap();
        cli_ctx.poll_all(0.016).unwrap();
        thread::sleep(Duration::from_millis(5));
    }

    // Graphical client reads back BOTH forwarded `pos` and server-created `target` as native MockVec3!
    cli_vm
        .compile_and_run_raw_program(
            r#"
            (define p (net-entity-get "cli" "hero" "pos"))
            (when (not (and (= (mock-vec3-x p) 1.5)
                            (= (mock-vec3-y p) -2.0)
                            (= (mock-vec3-z p) 3.25)))
              (error! "forwarded pos did not stay MockVec3!"))
            (define t (net-entity-get "cli" "hero" "target"))
            (when (not (and (= (mock-vec3-x t) 9.0)
                            (= (mock-vec3-y t) 8.0)
                            (= (mock-vec3-z t) 7.0)))
              (error! "server-created target did not decode into MockVec3"))
            "#,
        )
        .unwrap();

    cli_ctx.close_all();
    srv_ctx.close_all();
}

#[test]
fn named_prelude_module_and_persist_store_work_across_submodules_and_reload() {
    use scheme_net::{register_persist_into_engine, NetPersistStore};
    use std::path::PathBuf;

    let ctx = NetContext::new();
    let persist = NetPersistStore::new();
    let example_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("examples")
        .join("08_modular_server");

    // First VM: load modular server, run init and 3 ticks
    {
        let mut vm1 = Engine::new();
        vm1.add_search_directory(example_dir.clone());
        register_into_engine(&mut vm1, &ctx).unwrap();
        register_persist_into_engine(&mut vm1, &persist, &ctx).unwrap();

        // Verify state-set! returns the stored value (matching scheme_3d PersistStore)
        vm1.compile_and_run_raw_program(
            r#"
            (define ret (state-set! 'check-return 42))
            (when (not (= ret 42)) (error! "state-set! should return stored value"))
            "#,
        )
        .unwrap();

        let src = std::fs::read_to_string(example_dir.join("main.scm")).unwrap();
        vm1.compile_and_run_raw_program_with_path(src, example_dir.join("main.scm"))
            .unwrap();
        vm1.call_function_by_name_with_args("init", vec![]).unwrap();
        for _ in 0..3 {
            vm1.call_function_by_name_with_args("update", vec![steel::rvals::SteelVal::NumV(0.016)])
                .unwrap();
        }
    }

    assert_eq!(persist.get("ticks"), Some(NetValue::Int(3)));

    // Second VM (hot-reload): verify on-reload preserves ticks and continues incrementing
    {
        let mut vm2 = Engine::new();
        vm2.add_search_directory(example_dir.clone());
        register_into_engine(&mut vm2, &ctx).unwrap();
        register_persist_into_engine(&mut vm2, &persist, &ctx).unwrap();

        let src = std::fs::read_to_string(example_dir.join("main.scm")).unwrap();
        vm2.compile_and_run_raw_program_with_path(src, example_dir.join("main.scm"))
            .unwrap();
        vm2.call_function_by_name_with_args("on-reload", vec![])
            .unwrap();
        vm2.call_function_by_name_with_args("update", vec![steel::rvals::SteelVal::NumV(0.016)])
            .unwrap();
    }

    assert_eq!(persist.get("ticks"), Some(NetValue::Int(4)));
    ctx.close_all();
}

#[test]
fn runner_run_headless_library_api() {
    use scheme_net::{run_headless, HeadlessConfig};
    use std::path::PathBuf;

    let mut cfg = HeadlessConfig::new(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("examples")
            .join("08_modular_server"),
    );
    cfg.tick_hz = 120;
    cfg.max_ticks = 5;
    cfg.log_prefix = "scheme_engine".to_string();

    run_headless(cfg).expect("run_headless should exit cleanly after max_ticks");
}
