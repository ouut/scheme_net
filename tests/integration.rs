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
