use std::collections::BTreeMap;
#[cfg(not(target_arch = "wasm32"))]
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use steel::rvals::SteelVal;

use crate::codec::{CustomValueCodec, NetValue};
use crate::protocol::NetChannel;
use crate::sync::SyncEvent;

/// Connection lifecycle event polled from a server or client slot.
#[derive(Clone, Debug)]
pub enum NetEvent {
    /// Server: a client connected. Client: connected to server (client_id = self).
    Connected { client_id: u64 },
    /// Server: a client disconnected. Client: disconnected from server.
    Disconnected { client_id: u64, reason: String },
}

/// Decoded topic message received from the network.
#[derive(Clone, Debug)]
pub struct NetMessage {
    /// On server: sender's client_id. On client: 0 (server).
    pub sender_id: u64,
    pub channel: NetChannel,
    pub topic: String,
    pub payload: NetValue,
}

/// Basic runtime metrics for a slot.
#[derive(Clone, Debug, Default)]
pub struct NetStats {
    pub is_server: bool,
    pub connected: bool,
    pub client_count: usize,
    pub rtt_ms: f64,
    pub packet_loss: f64,
    pub bytes_sent_per_sec: f64,
    pub bytes_received_per_sec: f64,
}

#[cfg(not(target_arch = "wasm32"))]
mod native {
    use std::net::{SocketAddr, UdpSocket};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use renet::{RenetClient, RenetServer, ServerEvent};
    use renet_netcode::{
        ClientAuthentication, NetcodeClientTransport, NetcodeServerTransport,
        ServerAuthentication, ServerConfig,
    };

    use super::*;
    use crate::protocol::{
        decode_topic_message, default_connection_config, encode_topic_message, CH_SYNC_RELIABLE,
        CH_SYNC_UNRELIABLE, DEFAULT_PROTOCOL_ID,
    };
    use crate::sync::{ClientSyncWorld, ServerSyncWorld};

    fn current_unix_time() -> Duration {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
    }

    pub struct ServerEndpoint {
        pub requested_addr: String,
        pub local_addr: SocketAddr,
        pub max_clients: usize,
        pub server: RenetServer,
        pub transport: NetcodeServerTransport,
        pub sync: ServerSyncWorld,
        pub events: Vec<NetEvent>,
        pub inbox: Vec<NetMessage>,
    }

    pub struct ClientEndpoint {
        pub server_addr: SocketAddr,
        pub client_id: u64,
        pub client: RenetClient,
        pub transport: NetcodeClientTransport,
        pub sync: ClientSyncWorld,
        pub was_connected: bool,
        pub reported_disconnect: bool,
        pub events: Vec<NetEvent>,
        pub inbox: Vec<NetMessage>,
    }

    pub enum Endpoint {
        Server(Box<ServerEndpoint>),
        Client(Box<ClientEndpoint>),
    }

    impl Drop for Endpoint {
        fn drop(&mut self) {
            match self {
                Endpoint::Server(s) => {
                    s.transport.disconnect_all(&mut s.server);
                }
                Endpoint::Client(c) => {
                    c.transport.disconnect();
                }
            }
        }
    }

    impl ServerEndpoint {
        pub fn start(bind_addr: &str, max_clients: usize, protocol_id: u64) -> Result<Self, String> {
            let parsed: SocketAddr = bind_addr
                .parse()
                .map_err(|e| format!("invalid bind address '{bind_addr}': {e}"))?;
            let socket = UdpSocket::bind(parsed)
                .map_err(|e| format!("failed to bind UDP socket '{bind_addr}': {e}"))?;
            let local_addr = socket
                .local_addr()
                .map_err(|e| format!("failed to read local_addr: {e}"))?;

            let server = RenetServer::new(default_connection_config());
            let server_config = ServerConfig {
                current_time: current_unix_time(),
                max_clients,
                protocol_id,
                public_addresses: vec![local_addr],
                authentication: ServerAuthentication::Unsecure,
            };
            let transport = NetcodeServerTransport::new(server_config, socket)
                .map_err(|e| format!("failed to create NetcodeServerTransport: {e}"))?;

            Ok(Self {
                requested_addr: bind_addr.to_string(),
                local_addr,
                max_clients,
                server,
                transport,
                sync: ServerSyncWorld::new(),
                events: Vec::new(),
                inbox: Vec::new(),
            })
        }

        pub fn poll(&mut self, dt: Duration) -> Result<(), String> {
            self.server.update(dt);
            self.transport
                .update(dt, &mut self.server)
                .map_err(|e| format!("server transport update failed: {e}"))?;

            // 1. Handle connection lifecycle events and collect newly connected clients.
            let mut newly_connected = Vec::new();
            while let Some(ev) = self.server.get_event() {
                match ev {
                    ServerEvent::ClientConnected { client_id } => {
                        self.events.push(NetEvent::Connected { client_id });
                        newly_connected.push(client_id);
                    }
                    ServerEvent::ClientDisconnected { client_id, reason } => {
                        self.events.push(NetEvent::Disconnected {
                            client_id,
                            reason: reason.to_string(),
                        });
                    }
                }
            }

            // 2. Send dirty deltas only to existing clients (skip newly connected ones who will
            //    immediately receive the up-to-date FullSnapshot below, avoiding duplicate events).
            let (rel_delta, unrel_delta) = self.sync.take_dirty_packets();
            if rel_delta.is_some() || unrel_delta.is_some() {
                let all_clients = self.server.clients_id();
                for cid in all_clients {
                    if newly_connected.contains(&cid) {
                        continue;
                    }
                    if let Some(ref bytes) = rel_delta {
                        self.server.send_message(cid, CH_SYNC_RELIABLE, bytes.clone());
                    }
                    if let Some(ref bytes) = unrel_delta {
                        self.server
                            .send_message(cid, CH_SYNC_UNRELIABLE, bytes.clone());
                    }
                }
            }

            // 3. Send FullSnapshot to newly connected clients.
            if !newly_connected.is_empty() {
                let snapshot = self.sync.build_full_snapshot();
                for cid in newly_connected {
                    self.server
                        .send_message(cid, CH_SYNC_RELIABLE, snapshot.clone());
                }
            }

            // 3. Receive user topic messages from all connected clients.
            let client_ids = self.server.clients_id();
            for client_id in client_ids {
                for ch in NetChannel::ALL_USER_CHANNELS {
                    while let Some(raw) = self.server.receive_message(client_id, ch.id()) {
                        if let Ok((topic, payload)) = decode_topic_message(&raw) {
                            self.inbox.push(NetMessage {
                                sender_id: client_id,
                                channel: ch,
                                topic,
                                payload,
                            });
                        }
                    }
                }
            }

            self.transport.send_packets(&mut self.server);
            Ok(())
        }

        pub fn send(&mut self, client_id: u64, channel: NetChannel, topic: &str, payload: &NetValue) {
            let bytes = encode_topic_message(topic, payload);
            self.server.send_message(client_id, channel.id(), bytes);
        }

        pub fn broadcast(&mut self, channel: NetChannel, topic: &str, payload: &NetValue) {
            let bytes = encode_topic_message(topic, payload);
            self.server.broadcast_message(channel.id(), bytes);
        }

        pub fn broadcast_except(
            &mut self,
            except_client_id: u64,
            channel: NetChannel,
            topic: &str,
            payload: &NetValue,
        ) {
            let bytes = encode_topic_message(topic, payload);
            self.server
                .broadcast_message_except(except_client_id, channel.id(), bytes);
        }

        pub fn stats(&self) -> NetStats {
            NetStats {
                is_server: true,
                connected: true,
                client_count: self.server.connected_clients(),
                rtt_ms: 0.0,
                packet_loss: 0.0,
                bytes_sent_per_sec: 0.0,
                bytes_received_per_sec: 0.0,
            }
        }
    }

    impl ClientEndpoint {
        pub fn connect(
            server_addr_str: &str,
            client_id: u64,
            protocol_id: u64,
        ) -> Result<Self, String> {
            let server_addr: SocketAddr = server_addr_str
                .parse()
                .map_err(|e| format!("invalid server address '{server_addr_str}': {e}"))?;
            let bind_addr: SocketAddr = if server_addr.is_ipv6() {
                "[::]:0".parse().unwrap()
            } else {
                "0.0.0.0:0".parse().unwrap()
            };
            let socket = UdpSocket::bind(bind_addr)
                .map_err(|e| format!("failed to bind client UDP socket: {e}"))?;

            let client = RenetClient::new(default_connection_config());
            let auth = ClientAuthentication::Unsecure {
                protocol_id,
                client_id,
                server_addr,
                user_data: None,
            };
            let transport = NetcodeClientTransport::new(current_unix_time(), auth, socket)
                .map_err(|e| format!("failed to create NetcodeClientTransport: {e}"))?;

            Ok(Self {
                server_addr,
                client_id,
                client,
                transport,
                sync: ClientSyncWorld::new(),
                was_connected: false,
                reported_disconnect: false,
                events: Vec::new(),
                inbox: Vec::new(),
            })
        }

        pub fn poll(&mut self, dt: Duration) -> Result<(), String> {
            self.client.update(dt);
            if let Err(e) = self.transport.update(dt, &mut self.client) {
                if !self.reported_disconnect {
                    self.reported_disconnect = true;
                    self.was_connected = false;
                    self.events.push(NetEvent::Disconnected {
                        client_id: self.client_id,
                        reason: e.to_string(),
                    });
                }
                return Ok(());
            }

            if self.client.is_connected() && !self.was_connected {
                self.was_connected = true;
                self.reported_disconnect = false;
                self.events.push(NetEvent::Connected {
                    client_id: self.client_id,
                });
            } else if self.client.is_disconnected() && !self.reported_disconnect {
                self.reported_disconnect = true;
                self.was_connected = false;
                let reason = self
                    .client
                    .disconnect_reason()
                    .map(|r| r.to_string())
                    .unwrap_or_else(|| "disconnected".to_string());
                self.events.push(NetEvent::Disconnected {
                    client_id: self.client_id,
                    reason,
                });
            }

            // 1. Apply built-in entity replication packets.
            while let Some(raw) = self.client.receive_message(CH_SYNC_RELIABLE) {
                let _ = self.sync.apply_packet(&raw);
            }
            while let Some(raw) = self.client.receive_message(CH_SYNC_UNRELIABLE) {
                let _ = self.sync.apply_packet(&raw);
            }

            // 2. Receive user topic messages.
            for ch in NetChannel::ALL_USER_CHANNELS {
                while let Some(raw) = self.client.receive_message(ch.id()) {
                    if let Ok((topic, payload)) = decode_topic_message(&raw) {
                        self.inbox.push(NetMessage {
                            sender_id: 0,
                            channel: ch,
                            topic,
                            payload,
                        });
                    }
                }
            }

            if !self.client.is_disconnected() {
                let _ = self.transport.send_packets(&mut self.client);
            }
            Ok(())
        }

        pub fn send(&mut self, channel: NetChannel, topic: &str, payload: &NetValue) {
            let bytes = encode_topic_message(topic, payload);
            self.client.send_message(channel.id(), bytes);
        }

        pub fn stats(&self) -> NetStats {
            let info = self.client.network_info();
            NetStats {
                is_server: false,
                connected: self.client.is_connected(),
                client_count: usize::from(self.client.is_connected()),
                rtt_ms: info.rtt * 1000.0,
                packet_loss: info.packet_loss,
                bytes_sent_per_sec: info.bytes_sent_per_second,
                bytes_received_per_sec: info.bytes_received_per_second,
            }
        }
    }

    pub struct NetContextInner {
        pub protocol_id: u64,
        pub slots: HashMap<String, Endpoint>,
    }

    impl Default for NetContextInner {
        fn default() -> Self {
            Self {
                protocol_id: DEFAULT_PROTOCOL_ID,
                slots: HashMap::new(),
            }
        }
    }
}

#[cfg(target_arch = "wasm32")]
mod wasm_stub {
    use super::*;

    pub struct NetContextInner;

    impl Default for NetContextInner {
        fn default() -> Self {
            Self
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
use native::{ClientEndpoint, Endpoint, NetContextInner, ServerEndpoint};
#[cfg(target_arch = "wasm32")]
use wasm_stub::NetContextInner;

/// Host-owned registry of named network endpoints (servers and clients).
///
/// Cloning `NetContext` shares the same underlying endpoints so Steel VM hot-reloads
/// keep active Renet connections alive without dropping sockets or hitting port conflicts.
#[derive(Clone, Default)]
pub struct NetContext {
    inner: Arc<Mutex<NetContextInner>>,
    codec: Arc<Mutex<Option<Arc<dyn CustomValueCodec>>>>,
}

impl NetContext {
    pub fn new() -> Self {
        Self::default()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn with_protocol_id(protocol_id: u64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(NetContextInner {
                protocol_id,
                slots: HashMap::new(),
            })),
            codec: Arc::new(Mutex::new(None)),
        }
    }

    /// Attach a `CustomValueCodec` hook (builder style) for engine-specific `SteelVal` types.
    pub fn with_custom_codec(self, codec: Arc<dyn CustomValueCodec>) -> Self {
        self.set_custom_codec(codec);
        self
    }

    /// Set or replace the optional `CustomValueCodec` hook at runtime.
    pub fn set_custom_codec(&self, codec: Arc<dyn CustomValueCodec>) {
        let mut guard = self.codec.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Some(codec);
    }

    /// Return the currently registered `CustomValueCodec`, if any.
    pub fn custom_codec(&self) -> Option<Arc<dyn CustomValueCodec>> {
        self.codec
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Convert a `SteelVal` into a `NetValue`, consulting the registered `CustomValueCodec` if present.
    pub fn steel_to_net(&self, val: &SteelVal) -> Result<NetValue, String> {
        let hook = self.custom_codec();
        NetValue::from_steel_with_codec(val, hook.as_deref())
    }

    /// Convert a `NetValue` into a `SteelVal`, consulting the registered `CustomValueCodec` if present.
    pub fn net_to_steel(&self, val: NetValue) -> steel::rvals::Result<SteelVal> {
        let hook = self.custom_codec();
        val.into_steel_with_codec(hook.as_deref())
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn lock(&self) -> std::sync::MutexGuard<'_, NetContextInner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Idempotently start a UDP Renet server in the named slot.
    /// If the slot already hosts a server with the same bind address and max_clients, it is reused.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn start_server(
        &self,
        slot: &str,
        bind_addr: &str,
        max_clients: usize,
    ) -> Result<String, String> {
        let mut guard = self.lock();
        if let Some(Endpoint::Server(srv)) = guard.slots.get(slot) {
            if srv.requested_addr == bind_addr && srv.max_clients == max_clients {
                return Ok(slot.to_string());
            }
        }
        // Drop old slot first so its UDP port is freed before re-binding.
        guard.slots.remove(slot);
        let protocol_id = guard.protocol_id;
        let endpoint = ServerEndpoint::start(bind_addr, max_clients, protocol_id)?;
        guard
            .slots
            .insert(slot.to_string(), Endpoint::Server(Box::new(endpoint)));
        Ok(slot.to_string())
    }

    /// Idempotently connect a UDP Renet client in the named slot.
    /// If the slot already hosts a connected/connecting client with the same target and client_id, it is reused.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn connect_client(
        &self,
        slot: &str,
        server_addr: &str,
        client_id: u64,
    ) -> Result<String, String> {
        let mut guard = self.lock();
        if let Some(Endpoint::Client(cli)) = guard.slots.get(slot) {
            if cli.server_addr.to_string() == server_addr
                && cli.client_id == client_id
                && !cli.client.is_disconnected()
            {
                return Ok(slot.to_string());
            }
        }
        guard.slots.remove(slot);
        let protocol_id = guard.protocol_id;
        let endpoint = ClientEndpoint::connect(server_addr, client_id, protocol_id)?;
        guard
            .slots
            .insert(slot.to_string(), Endpoint::Client(Box::new(endpoint)));
        Ok(slot.to_string())
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn local_addr(&self, slot: &str) -> Result<String, String> {
        let guard = self.lock();
        match guard.slots.get(slot) {
            Some(Endpoint::Server(srv)) => Ok(srv.local_addr.to_string()),
            Some(Endpoint::Client(cli)) => Ok(cli.server_addr.to_string()),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn poll(&self, slot: &str, dt_secs: f64) -> Result<(), String> {
        let dt = std::time::Duration::from_secs_f64(dt_secs.max(0.0));
        let mut guard = self.lock();
        match guard.slots.get_mut(slot) {
            Some(Endpoint::Server(srv)) => srv.poll(dt),
            Some(Endpoint::Client(cli)) => cli.poll(dt),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn poll_all(&self, dt_secs: f64) -> Result<(), String> {
        let dt = std::time::Duration::from_secs_f64(dt_secs.max(0.0));
        let mut guard = self.lock();
        for endpoint in guard.slots.values_mut() {
            match endpoint {
                Endpoint::Server(srv) => srv.poll(dt)?,
                Endpoint::Client(cli) => cli.poll(dt)?,
            }
        }
        Ok(())
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn drain_events(&self, slot: &str) -> Result<Vec<NetEvent>, String> {
        let mut guard = self.lock();
        match guard.slots.get_mut(slot) {
            Some(Endpoint::Server(srv)) => Ok(std::mem::take(&mut srv.events)),
            Some(Endpoint::Client(cli)) => Ok(std::mem::take(&mut cli.events)),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn drain_messages(&self, slot: &str) -> Result<Vec<NetMessage>, String> {
        let mut guard = self.lock();
        match guard.slots.get_mut(slot) {
            Some(Endpoint::Server(srv)) => Ok(std::mem::take(&mut srv.inbox)),
            Some(Endpoint::Client(cli)) => Ok(std::mem::take(&mut cli.inbox)),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn server_send(
        &self,
        slot: &str,
        client_id: u64,
        channel: NetChannel,
        topic: &str,
        payload: &NetValue,
    ) -> Result<(), String> {
        let mut guard = self.lock();
        match guard.slots.get_mut(slot) {
            Some(Endpoint::Server(srv)) => {
                srv.send(client_id, channel, topic, payload);
                Ok(())
            }
            Some(Endpoint::Client(_)) => Err(format!("slot '{slot}' is a client, not a server")),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn server_broadcast(
        &self,
        slot: &str,
        channel: NetChannel,
        topic: &str,
        payload: &NetValue,
    ) -> Result<(), String> {
        let mut guard = self.lock();
        match guard.slots.get_mut(slot) {
            Some(Endpoint::Server(srv)) => {
                srv.broadcast(channel, topic, payload);
                Ok(())
            }
            Some(Endpoint::Client(_)) => Err(format!("slot '{slot}' is a client, not a server")),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn server_broadcast_except(
        &self,
        slot: &str,
        except_client_id: u64,
        channel: NetChannel,
        topic: &str,
        payload: &NetValue,
    ) -> Result<(), String> {
        let mut guard = self.lock();
        match guard.slots.get_mut(slot) {
            Some(Endpoint::Server(srv)) => {
                srv.broadcast_except(except_client_id, channel, topic, payload);
                Ok(())
            }
            Some(Endpoint::Client(_)) => Err(format!("slot '{slot}' is a client, not a server")),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn client_send(
        &self,
        slot: &str,
        channel: NetChannel,
        topic: &str,
        payload: &NetValue,
    ) -> Result<(), String> {
        let mut guard = self.lock();
        match guard.slots.get_mut(slot) {
            Some(Endpoint::Client(cli)) => {
                cli.send(channel, topic, payload);
                Ok(())
            }
            Some(Endpoint::Server(_)) => Err(format!("slot '{slot}' is a server, not a client")),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn server_clients(&self, slot: &str) -> Result<Vec<u64>, String> {
        let guard = self.lock();
        match guard.slots.get(slot) {
            Some(Endpoint::Server(srv)) => Ok(srv.server.clients_id()),
            Some(Endpoint::Client(_)) => Err(format!("slot '{slot}' is a client, not a server")),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn server_disconnect(&self, slot: &str, client_id: u64) -> Result<(), String> {
        let mut guard = self.lock();
        match guard.slots.get_mut(slot) {
            Some(Endpoint::Server(srv)) => {
                srv.server.disconnect(client_id);
                Ok(())
            }
            Some(Endpoint::Client(_)) => Err(format!("slot '{slot}' is a client, not a server")),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn is_connected(&self, slot: &str) -> Result<bool, String> {
        let guard = self.lock();
        match guard.slots.get(slot) {
            Some(Endpoint::Server(_)) => Ok(true),
            Some(Endpoint::Client(cli)) => Ok(cli.client.is_connected()),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn stats(&self, slot: &str) -> Result<NetStats, String> {
        let guard = self.lock();
        match guard.slots.get(slot) {
            Some(Endpoint::Server(srv)) => Ok(srv.stats()),
            Some(Endpoint::Client(cli)) => Ok(cli.stats()),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn close(&self, slot: &str) -> bool {
        self.lock().slots.remove(slot).is_some()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn close_all(&self) {
        self.lock().slots.clear();
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn has_slot(&self, slot: &str) -> bool {
        self.lock().slots.contains_key(slot)
    }

    // ---- Built-in entity attribute replication ----

    #[cfg(not(target_arch = "wasm32"))]
    pub fn entity_set(
        &self,
        slot: &str,
        eid: String,
        key: String,
        val: NetValue,
        reliable: bool,
    ) -> Result<(), String> {
        let mut guard = self.lock();
        match guard.slots.get_mut(slot) {
            Some(Endpoint::Server(srv)) => {
                srv.sync.set_attr(eid, key, val, reliable);
                Ok(())
            }
            Some(Endpoint::Client(_)) => Err(format!(
                "slot '{slot}' is a client; entity state is server-authoritative"
            )),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn entity_remove_attr(&self, slot: &str, eid: &str, key: &str) -> Result<bool, String> {
        let mut guard = self.lock();
        match guard.slots.get_mut(slot) {
            Some(Endpoint::Server(srv)) => Ok(srv.sync.remove_attr(eid, key)),
            Some(Endpoint::Client(_)) => Err(format!(
                "slot '{slot}' is a client; entity state is server-authoritative"
            )),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn entity_remove(&self, slot: &str, eid: &str) -> Result<bool, String> {
        let mut guard = self.lock();
        match guard.slots.get_mut(slot) {
            Some(Endpoint::Server(srv)) => Ok(srv.sync.remove_entity(eid)),
            Some(Endpoint::Client(_)) => Err(format!(
                "slot '{slot}' is a client; entity state is server-authoritative"
            )),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn entity_get(&self, slot: &str, eid: &str, key: &str) -> Result<Option<NetValue>, String> {
        let guard = self.lock();
        match guard.slots.get(slot) {
            Some(Endpoint::Server(srv)) => Ok(srv.sync.get_attr(eid, key).cloned()),
            Some(Endpoint::Client(cli)) => Ok(cli.sync.get_attr(eid, key).cloned()),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn entity_has(&self, slot: &str, eid: &str) -> Result<bool, String> {
        let guard = self.lock();
        match guard.slots.get(slot) {
            Some(Endpoint::Server(srv)) => Ok(srv.sync.has_entity(eid)),
            Some(Endpoint::Client(cli)) => Ok(cli.sync.has_entity(eid)),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn entities(&self, slot: &str) -> Result<Vec<String>, String> {
        let guard = self.lock();
        match guard.slots.get(slot) {
            Some(Endpoint::Server(srv)) => Ok(srv.sync.entity_ids()),
            Some(Endpoint::Client(cli)) => Ok(cli.sync.entity_ids()),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn entity_attrs(
        &self,
        slot: &str,
        eid: &str,
    ) -> Result<Option<BTreeMap<String, NetValue>>, String> {
        let guard = self.lock();
        match guard.slots.get(slot) {
            Some(Endpoint::Server(srv)) => Ok(srv.sync.entity_attrs(eid).cloned()),
            Some(Endpoint::Client(cli)) => Ok(cli.sync.entity_attrs(eid).cloned()),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn drain_sync_events(&self, slot: &str) -> Result<Vec<SyncEvent>, String> {
        let mut guard = self.lock();
        match guard.slots.get_mut(slot) {
            Some(Endpoint::Client(cli)) => Ok(cli.sync.drain_events()),
            Some(Endpoint::Server(_)) => Ok(Vec::new()),
            None => Err(format!("unknown network slot '{slot}'")),
        }
    }

    // ---- wasm32 stubs so scheme_3d can still compile for web ----

    #[cfg(target_arch = "wasm32")]
    fn wasm_unsupported<T>() -> Result<T, String> {
        Err("UDP renet_netcode transport is not available on wasm32 yet".to_string())
    }

    #[cfg(target_arch = "wasm32")]
    pub fn start_server(&self, _slot: &str, _bind_addr: &str, _max_clients: usize) -> Result<String, String> {
        Self::wasm_unsupported()
    }
    #[cfg(target_arch = "wasm32")]
    pub fn connect_client(&self, _slot: &str, _server_addr: &str, _client_id: u64) -> Result<String, String> {
        Self::wasm_unsupported()
    }
    #[cfg(target_arch = "wasm32")]
    pub fn local_addr(&self, _slot: &str) -> Result<String, String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn poll(&self, _slot: &str, _dt_secs: f64) -> Result<(), String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn poll_all(&self, _dt_secs: f64) -> Result<(), String> { Ok(()) }
    #[cfg(target_arch = "wasm32")]
    pub fn drain_events(&self, _slot: &str) -> Result<Vec<NetEvent>, String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn drain_messages(&self, _slot: &str) -> Result<Vec<NetMessage>, String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn server_send(&self, _slot: &str, _cid: u64, _ch: NetChannel, _topic: &str, _payload: &NetValue) -> Result<(), String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn server_broadcast(&self, _slot: &str, _ch: NetChannel, _topic: &str, _payload: &NetValue) -> Result<(), String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn server_broadcast_except(&self, _slot: &str, _except: u64, _ch: NetChannel, _topic: &str, _payload: &NetValue) -> Result<(), String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn client_send(&self, _slot: &str, _ch: NetChannel, _topic: &str, _payload: &NetValue) -> Result<(), String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn server_clients(&self, _slot: &str) -> Result<Vec<u64>, String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn server_disconnect(&self, _slot: &str, _cid: u64) -> Result<(), String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn is_connected(&self, _slot: &str) -> Result<bool, String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn stats(&self, _slot: &str) -> Result<NetStats, String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn close(&self, _slot: &str) -> bool { false }
    #[cfg(target_arch = "wasm32")]
    pub fn close_all(&self) {}
    #[cfg(target_arch = "wasm32")]
    pub fn has_slot(&self, _slot: &str) -> bool { false }
    #[cfg(target_arch = "wasm32")]
    pub fn entity_set(&self, _slot: &str, _eid: String, _key: String, _val: NetValue, _reliable: bool) -> Result<(), String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn entity_remove_attr(&self, _slot: &str, _eid: &str, _key: &str) -> Result<bool, String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn entity_remove(&self, _slot: &str, _eid: &str) -> Result<bool, String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn entity_get(&self, _slot: &str, _eid: &str, _key: &str) -> Result<Option<NetValue>, String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn entity_has(&self, _slot: &str, _eid: &str) -> Result<bool, String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn entities(&self, _slot: &str) -> Result<Vec<String>, String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn entity_attrs(&self, _slot: &str, _eid: &str) -> Result<Option<BTreeMap<String, NetValue>>, String> { Self::wasm_unsupported() }
    #[cfg(target_arch = "wasm32")]
    pub fn drain_sync_events(&self, _slot: &str) -> Result<Vec<SyncEvent>, String> { Self::wasm_unsupported() }
}
