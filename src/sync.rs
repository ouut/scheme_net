use std::collections::{BTreeMap, BTreeSet};

use crate::codec::{write_string, write_varint_u64, Cursor, NetValue};

const SYNC_TAG_FULL_SNAPSHOT: u8 = 0x01;
const SYNC_TAG_DELTA: u8 = 0x02;

/// Decoded wire packet for entity attribute replication.
#[derive(Clone, Debug, PartialEq)]
pub enum SyncPacket {
    FullSnapshot {
        entities: Vec<(String, Vec<(String, NetValue)>)>,
    },
    Delta {
        upserts: Vec<(String, Vec<(String, NetValue)>)>,
        removed_attrs: Vec<(String, Vec<String>)>,
        removed_entities: Vec<String>,
    },
}

impl SyncPacket {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(64);
        match self {
            SyncPacket::FullSnapshot { entities } => {
                buf.push(SYNC_TAG_FULL_SNAPSHOT);
                write_entity_list(&mut buf, entities);
            }
            SyncPacket::Delta {
                upserts,
                removed_attrs,
                removed_entities,
            } => {
                buf.push(SYNC_TAG_DELTA);
                write_entity_list(&mut buf, upserts);
                write_varint_u64(&mut buf, removed_attrs.len() as u64);
                for (eid, keys) in removed_attrs {
                    write_string(&mut buf, eid);
                    write_varint_u64(&mut buf, keys.len() as u64);
                    for k in keys {
                        write_string(&mut buf, k);
                    }
                }
                write_varint_u64(&mut buf, removed_entities.len() as u64);
                for eid in removed_entities {
                    write_string(&mut buf, eid);
                }
            }
        }
        buf
    }

    pub fn decode(data: &[u8]) -> Result<Self, String> {
        let mut cursor = Cursor::new(data);
        let tag = cursor.read_u8()?;
        let pkt = match tag {
            SYNC_TAG_FULL_SNAPSHOT => {
                let entities = read_entity_list(&mut cursor)?;
                SyncPacket::FullSnapshot { entities }
            }
            SYNC_TAG_DELTA => {
                let upserts = read_entity_list(&mut cursor)?;
                let rem_attr_len = cursor.read_collection_len()?;
                let mut removed_attrs = Vec::with_capacity(rem_attr_len);
                for _ in 0..rem_attr_len {
                    let eid = cursor.read_string()?;
                    let key_len = cursor.read_collection_len()?;
                    let mut keys = Vec::with_capacity(key_len);
                    for _ in 0..key_len {
                        keys.push(cursor.read_string()?);
                    }
                    removed_attrs.push((eid, keys));
                }
                let rem_ent_len = cursor.read_collection_len()?;
                let mut removed_entities = Vec::with_capacity(rem_ent_len);
                for _ in 0..rem_ent_len {
                    removed_entities.push(cursor.read_string()?);
                }
                SyncPacket::Delta {
                    upserts,
                    removed_attrs,
                    removed_entities,
                }
            }
            other => return Err(format!("unknown SyncPacket tag: 0x{other:02x}")),
        };
        if cursor.remaining() != 0 {
            return Err("trailing bytes in SyncPacket".to_string());
        }
        Ok(pkt)
    }
}

type EntityEntry = (String, Vec<(String, NetValue)>);

fn write_entity_list(buf: &mut Vec<u8>, entities: &[EntityEntry]) {
    write_varint_u64(buf, entities.len() as u64);
    for (eid, attrs) in entities {
        write_string(buf, eid);
        write_varint_u64(buf, attrs.len() as u64);
        for (k, v) in attrs {
            write_string(buf, k);
            v.encode(buf);
        }
    }
}

fn read_entity_list(cursor: &mut Cursor<'_>) -> Result<Vec<EntityEntry>, String> {
    let len = cursor.read_collection_len()?;
    let mut entities = Vec::with_capacity(len);
    for _ in 0..len {
        let eid = cursor.read_string()?;
        let attr_len = cursor.read_collection_len()?;
        let mut attrs = Vec::with_capacity(attr_len);
        for _ in 0..attr_len {
            let k = cursor.read_string()?;
            let v = NetValue::decode_from(cursor, 0)?;
            attrs.push((k, v));
        }
        entities.push((eid, attrs));
    }
    Ok(entities)
}

/// Authoritative server-side entity attribute table with dirty tracking.
#[derive(Default, Debug)]
pub struct ServerSyncWorld {
    entities: BTreeMap<String, BTreeMap<String, NetValue>>,
    dirty_reliable: BTreeMap<String, BTreeSet<String>>,
    dirty_unreliable: BTreeMap<String, BTreeSet<String>>,
    removed_attrs: BTreeMap<String, BTreeSet<String>>,
    removed_entities: BTreeSet<String>,
}

impl ServerSyncWorld {
    pub fn new() -> Self {
        Self::default()
    }

    /// Set an entity attribute. Only marks dirty if the value actually changed.
    pub fn set_attr(&mut self, eid: String, key: String, val: NetValue, reliable: bool) {
        let entry = self.entities.entry(eid.clone()).or_default();
        if entry.get(&key) == Some(&val) {
            return;
        }
        entry.insert(key.clone(), val);

        // If this attr was previously marked removed in the same tick, cancel attr removal.
        // Note: intentionally keep `eid` in `removed_entities` if the entity was removed earlier
        // in the same tick; the client applies `removed_entities` before `upserts`, ensuring a
        // clean reset of all stale attributes on same-tick entity recreation.
        if let Some(rem) = self.removed_attrs.get_mut(&eid) {
            rem.remove(&key);
        }

        if reliable {
            self.dirty_reliable.entry(eid.clone()).or_default().insert(key.clone());
            if let Some(unrel) = self.dirty_unreliable.get_mut(&eid) {
                unrel.remove(&key);
            }
        } else {
            // If already queued on reliable channel for this tick, keep it reliable.
            let already_reliable = self
                .dirty_reliable
                .get(&eid)
                .map(|s| s.contains(&key))
                .unwrap_or(false);
            if !already_reliable {
                self.dirty_unreliable.entry(eid).or_default().insert(key);
            }
        }
    }

    pub fn remove_attr(&mut self, eid: &str, key: &str) -> bool {
        let Some(attrs) = self.entities.get_mut(eid) else {
            return false;
        };
        if attrs.remove(key).is_none() {
            return false;
        }
        if let Some(s) = self.dirty_reliable.get_mut(eid) {
            s.remove(key);
        }
        if let Some(s) = self.dirty_unreliable.get_mut(eid) {
            s.remove(key);
        }
        self.removed_attrs
            .entry(eid.to_string())
            .or_default()
            .insert(key.to_string());
        true
    }

    pub fn remove_entity(&mut self, eid: &str) -> bool {
        if self.entities.remove(eid).is_none() {
            return false;
        }
        self.dirty_reliable.remove(eid);
        self.dirty_unreliable.remove(eid);
        self.removed_attrs.remove(eid);
        self.removed_entities.insert(eid.to_string());
        true
    }

    pub fn get_attr(&self, eid: &str, key: &str) -> Option<&NetValue> {
        self.entities.get(eid).and_then(|m| m.get(key))
    }

    pub fn has_entity(&self, eid: &str) -> bool {
        self.entities.contains_key(eid)
    }

    pub fn entity_ids(&self) -> Vec<String> {
        self.entities.keys().cloned().collect()
    }

    pub fn entity_attrs(&self, eid: &str) -> Option<&BTreeMap<String, NetValue>> {
        self.entities.get(eid)
    }

    /// Build a full snapshot packet for a newly connected client.
    pub fn build_full_snapshot(&self) -> Vec<u8> {
        let entities = self
            .entities
            .iter()
            .map(|(eid, attrs)| {
                let pairs = attrs
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect::<Vec<_>>();
                (eid.clone(), pairs)
            })
            .collect::<Vec<_>>();

        SyncPacket::FullSnapshot { entities }.encode()
    }

    /// Flush dirty state into `(Option<reliable_delta_bytes>, Option<unreliable_delta_bytes>)`.
    pub fn take_dirty_packets(&mut self) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
        let reliable_pkt = if !self.dirty_reliable.is_empty()
            || !self.removed_attrs.is_empty()
            || !self.removed_entities.is_empty()
        {
            let mut upserts = Vec::new();
            for (eid, keys) in std::mem::take(&mut self.dirty_reliable) {
                if let Some(attrs) = self.entities.get(&eid) {
                    let mut pairs = Vec::new();
                    for k in keys {
                        if let Some(v) = attrs.get(&k) {
                            pairs.push((k, v.clone()));
                        }
                    }
                    if !pairs.is_empty() {
                        upserts.push((eid, pairs));
                    }
                }
            }
            let removed_attrs = std::mem::take(&mut self.removed_attrs)
                .into_iter()
                .filter(|(_, keys)| !keys.is_empty())
                .map(|(eid, keys)| (eid, keys.into_iter().collect()))
                .collect::<Vec<_>>();
            let removed_entities = std::mem::take(&mut self.removed_entities)
                .into_iter()
                .collect::<Vec<_>>();

            if upserts.is_empty() && removed_attrs.is_empty() && removed_entities.is_empty() {
                None
            } else {
                Some(
                    SyncPacket::Delta {
                        upserts,
                        removed_attrs,
                        removed_entities,
                    }
                    .encode(),
                )
            }
        } else {
            None
        };

        let unreliable_pkt = if !self.dirty_unreliable.is_empty() {
            let mut upserts = Vec::new();
            for (eid, keys) in std::mem::take(&mut self.dirty_unreliable) {
                if let Some(attrs) = self.entities.get(&eid) {
                    let mut pairs = Vec::new();
                    for k in keys {
                        if let Some(v) = attrs.get(&k) {
                            pairs.push((k, v.clone()));
                        }
                    }
                    if !pairs.is_empty() {
                        upserts.push((eid, pairs));
                    }
                }
            }
            if upserts.is_empty() {
                None
            } else {
                Some(
                    SyncPacket::Delta {
                        upserts,
                        removed_attrs: Vec::new(),
                        removed_entities: Vec::new(),
                    }
                    .encode(),
                )
            }
        } else {
            None
        };

        (reliable_pkt, unreliable_pkt)
    }
}

/// Client-side entity replication event emitted during `poll`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyncEvent {
    Snapshot,
    EntitySpawned(String),
    AttrUpdated(String, String),
    AttrRemoved(String, String),
    EntityRemoved(String),
}

/// Client-side replicated mirror of the server entity attribute table.
#[derive(Default, Debug)]
pub struct ClientSyncWorld {
    entities: BTreeMap<String, BTreeMap<String, NetValue>>,
    events: Vec<SyncEvent>,
}

impl ClientSyncWorld {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply_packet(&mut self, data: &[u8]) -> Result<(), String> {
        let pkt = SyncPacket::decode(data)?;
        match pkt {
            SyncPacket::FullSnapshot { entities } => {
                self.entities.clear();
                for (eid, attrs) in entities {
                    let map: BTreeMap<String, NetValue> = attrs.into_iter().collect();
                    self.entities.insert(eid.clone(), map);
                    self.events.push(SyncEvent::EntitySpawned(eid));
                }
                self.events.push(SyncEvent::Snapshot);
            }
            SyncPacket::Delta {
                upserts,
                removed_attrs,
                removed_entities,
            } => {
                // Apply entity removals first so same-tick remove + recreate starts from a clean slate.
                for eid in removed_entities {
                    if self.entities.remove(&eid).is_some() {
                        self.events.push(SyncEvent::EntityRemoved(eid));
                    }
                }
                for (eid, attrs) in upserts {
                    let is_new = !self.entities.contains_key(&eid);
                    let entry = self.entities.entry(eid.clone()).or_default();
                    if is_new {
                        self.events.push(SyncEvent::EntitySpawned(eid.clone()));
                    }
                    for (k, v) in attrs {
                        entry.insert(k.clone(), v);
                        self.events.push(SyncEvent::AttrUpdated(eid.clone(), k));
                    }
                }
                for (eid, keys) in removed_attrs {
                    if let Some(entry) = self.entities.get_mut(&eid) {
                        for k in keys {
                            if entry.remove(&k).is_some() {
                                self.events.push(SyncEvent::AttrRemoved(eid.clone(), k));
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub fn drain_events(&mut self) -> Vec<SyncEvent> {
        std::mem::take(&mut self.events)
    }

    pub fn get_attr(&self, eid: &str, key: &str) -> Option<&NetValue> {
        self.entities.get(eid).and_then(|m| m.get(key))
    }

    pub fn has_entity(&self, eid: &str) -> bool {
        self.entities.contains_key(eid)
    }

    pub fn entity_ids(&self) -> Vec<String> {
        self.entities.keys().cloned().collect()
    }

    pub fn entity_attrs(&self, eid: &str) -> Option<&BTreeMap<String, NetValue>> {
        self.entities.get(eid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dirty_tracking_and_snapshot_replication() {
        let mut server = ServerSyncWorld::new();
        server.set_attr("p1".into(), "hp".into(), NetValue::Int(100), true);
        server.set_attr(
            "p1".into(),
            "pos".into(),
            NetValue::Vec(vec![NetValue::Float(1.0), NetValue::Float(2.0)]),
            false,
        );

        let (rel, unrel) = server.take_dirty_packets();
        assert!(rel.is_some());
        assert!(unrel.is_some());

        // Setting same value again produces no dirty packets.
        server.set_attr("p1".into(), "hp".into(), NetValue::Int(100), true);
        let (rel2, unrel2) = server.take_dirty_packets();
        assert!(rel2.is_none());
        assert!(unrel2.is_none());

        // Apply delta on client 1
        let mut c1 = ClientSyncWorld::new();
        c1.apply_packet(&rel.unwrap()).unwrap();
        c1.apply_packet(&unrel.unwrap()).unwrap();
        assert_eq!(c1.get_attr("p1", "hp"), Some(&NetValue::Int(100)));

        // Late-joining client 2 receives full snapshot
        let snap = server.build_full_snapshot();
        let mut c2 = ClientSyncWorld::new();
        c2.apply_packet(&snap).unwrap();
        assert_eq!(c2.get_attr("p1", "hp"), Some(&NetValue::Int(100)));
        assert!(c2.has_entity("p1"));
    }

    #[test]
    fn same_tick_remove_and_recreate_clears_stale_attrs() {
        let mut server = ServerSyncWorld::new();
        server.set_attr("e1".into(), "hp".into(), NetValue::Int(100), true);
        server.set_attr(
            "e1".into(),
            "buff".into(),
            NetValue::String("shield".into()),
            true,
        );
        let (init_rel, _) = server.take_dirty_packets();

        let mut client = ClientSyncWorld::new();
        client.apply_packet(&init_rel.unwrap()).unwrap();
        assert_eq!(
            client.get_attr("e1", "buff"),
            Some(&NetValue::String("shield".into()))
        );

        // Same tick: remove entity e1 and recreate it with only hp=50 (no buff)
        server.remove_entity("e1");
        server.set_attr("e1".into(), "hp".into(), NetValue::Int(50), true);
        let (recreate_rel, _) = server.take_dirty_packets();

        client.apply_packet(&recreate_rel.unwrap()).unwrap();
        assert_eq!(client.get_attr("e1", "hp"), Some(&NetValue::Int(50)));
        assert_eq!(client.get_attr("e1", "buff"), None);
    }
}
