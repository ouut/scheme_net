use std::time::Duration;

use renet::{ChannelConfig, ConnectionConfig, SendType};

use crate::codec::{write_string, Cursor, NetValue};

/// Protocol ID used by renet_netcode handshakes.
pub const DEFAULT_PROTOCOL_ID: u64 = 0x5343_4845_4D45_4E54; // "SCHEMENT"

/// Channel IDs shared between client and server.
pub const CH_RELIABLE_ORDERED: u8 = 0;
pub const CH_RELIABLE_UNORDERED: u8 = 1;
pub const CH_UNRELIABLE: u8 = 2;
pub const CH_SYNC_RELIABLE: u8 = 3;
pub const CH_SYNC_UNRELIABLE: u8 = 4;

/// User-facing channel selector.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NetChannel {
    Reliable,
    ReliableUnordered,
    Unreliable,
}

impl NetChannel {
    pub fn id(self) -> u8 {
        match self {
            NetChannel::Reliable => CH_RELIABLE_ORDERED,
            NetChannel::ReliableUnordered => CH_RELIABLE_UNORDERED,
            NetChannel::Unreliable => CH_UNRELIABLE,
        }
    }

    pub fn symbol_name(self) -> &'static str {
        match self {
            NetChannel::Reliable => "reliable",
            NetChannel::ReliableUnordered => "reliable-unordered",
            NetChannel::Unreliable => "unreliable",
        }
    }

    pub fn from_name(name: &str) -> Result<Self, String> {
        match name {
            "reliable" | "reliable-ordered" => Ok(NetChannel::Reliable),
            "reliable-unordered" => Ok(NetChannel::ReliableUnordered),
            "unreliable" => Ok(NetChannel::Unreliable),
            other => Err(format!(
                "unknown channel '{other}' (expected 'reliable, 'reliable-unordered, or 'unreliable)"
            )),
        }
    }

    pub const ALL_USER_CHANNELS: [NetChannel; 3] = [
        NetChannel::Reliable,
        NetChannel::ReliableUnordered,
        NetChannel::Unreliable,
    ];
}

/// Build the default 5-channel Renet ConnectionConfig.
pub fn default_connection_config() -> ConnectionConfig {
    let channels = vec![
        ChannelConfig {
            channel_id: CH_RELIABLE_ORDERED,
            max_memory_usage_bytes: 5 * 1024 * 1024,
            send_type: SendType::ReliableOrdered {
                resend_time: Duration::from_millis(200),
            },
        },
        ChannelConfig {
            channel_id: CH_RELIABLE_UNORDERED,
            max_memory_usage_bytes: 5 * 1024 * 1024,
            send_type: SendType::ReliableUnordered {
                resend_time: Duration::from_millis(200),
            },
        },
        ChannelConfig {
            channel_id: CH_UNRELIABLE,
            max_memory_usage_bytes: 5 * 1024 * 1024,
            send_type: SendType::Unreliable,
        },
        ChannelConfig {
            channel_id: CH_SYNC_RELIABLE,
            max_memory_usage_bytes: 10 * 1024 * 1024,
            send_type: SendType::ReliableOrdered {
                resend_time: Duration::from_millis(200),
            },
        },
        ChannelConfig {
            channel_id: CH_SYNC_UNRELIABLE,
            max_memory_usage_bytes: 5 * 1024 * 1024,
            send_type: SendType::Unreliable,
        },
    ];

    ConnectionConfig {
        available_bytes_per_tick: 128 * 1024,
        server_channels_config: channels.clone(),
        client_channels_config: channels,
    }
}

/// Encode a topic-tagged user message: `[topic: string][payload: NetValue]`.
pub fn encode_topic_message(topic: &str, payload: &NetValue) -> Vec<u8> {
    let mut buf = Vec::with_capacity(topic.len() + 32);
    write_string(&mut buf, topic);
    payload.encode(&mut buf);
    buf
}

/// Decode a topic-tagged user message.
pub fn decode_topic_message(data: &[u8]) -> Result<(String, NetValue), String> {
    let mut cursor = Cursor::new(data);
    let topic = cursor.read_string()?;
    let payload = NetValue::decode_from(&mut cursor, 0)?;
    if cursor.remaining() != 0 {
        return Err("trailing bytes in topic message".to_string());
    }
    Ok((topic, payload))
}
