use std::collections::HashMap;

use steel::rvals::{
    AsRefSteelVal, Custom, FromSteelVal, IntoSteelVal, SteelByteVector, SteelString, SteelVal,
    SteelVector,
};
use steel::stop;

/// Maximum nesting depth when decoding untrusted network payloads.
pub const MAX_DECODE_DEPTH: usize = 32;
/// Maximum number of elements in a single decoded list/vector/map.
pub const MAX_COLLECTION_LEN: usize = 65_536;
/// Maximum byte length of a single decoded string/symbol/bytevector.
pub const MAX_BYTES_LEN: usize = 4 * 1024 * 1024;

const TAG_NIL: u8 = 0x00;
const TAG_FALSE: u8 = 0x01;
const TAG_TRUE: u8 = 0x02;
const TAG_INT: u8 = 0x03;
const TAG_FLOAT: u8 = 0x04;
const TAG_STRING: u8 = 0x05;
const TAG_SYMBOL: u8 = 0x06;
const TAG_BYTES: u8 = 0x07;
const TAG_LIST: u8 = 0x08;
const TAG_VEC: u8 = 0x09;
const TAG_MAP: u8 = 0x0A;
const TAG_VEC2: u8 = 0x0B;
const TAG_VEC3: u8 = 0x0C;
const TAG_COLOR: u8 = 0x0D;
const TAG_RECT: u8 = 0x0E;

/// Optional host hook for converting engine-specific custom `SteelVal` types
/// (such as `MqVec2`, `MqVec3`, `MqColor`, `MqRect` in `scheme_3d`) directly
/// to and from compact `NetValue` wire representations.
pub trait CustomValueCodec: Send + Sync {
    fn try_from_steel(&self, val: &SteelVal) -> Option<Result<NetValue, String>>;
    fn try_into_steel(&self, val: &NetValue) -> Option<steel::rvals::Result<SteelVal>>;
}

/// Lightweight wrapper allowing headless servers (without `scheme_3d`) to construct
/// and transmit compact `Vec2` / `Vec3` / `Color` / `Rect` wire values via
/// `(net-vec2 ...)`, `(net-vec3 ...)`, `(net-color ...)`, `(net-rect ...)`.
#[derive(Clone, Debug, PartialEq)]
pub struct NetPacked(pub NetValue);

impl Custom for NetPacked {
    fn fmt(&self) -> Option<std::result::Result<String, std::fmt::Error>> {
        Some(Ok(format!("#<net-packed {:?}>", self.0)))
    }

    fn equality_hint(&self, other: &dyn steel::rvals::CustomType) -> bool {
        other
            .as_any_ref()
            .downcast_ref::<NetPacked>()
            .map(|rhs| self.0 == rhs.0)
            .unwrap_or(false)
    }
}

/// Serializable value representation shared between Steel Scheme and the binary wire codec.
#[derive(Clone, Debug, PartialEq)]
pub enum NetValue {
    Nil,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Symbol(String),
    Bytes(Vec<u8>),
    List(Vec<NetValue>),
    Vec(Vec<NetValue>),
    Map(Vec<(NetValue, NetValue)>),
    /// Compact 2D float32 vector (8 bytes on the wire).
    Vec2([f32; 2]),
    /// Compact 3D float32 vector (12 bytes on the wire).
    Vec3([f32; 3]),
    /// Compact RGBA float32 color (16 bytes on the wire).
    Color([f32; 4]),
    /// Compact XYWH float32 rectangle (16 bytes on the wire).
    Rect([f32; 4]),
}

impl NetValue {
    pub fn from_steel(val: &SteelVal) -> Result<Self, String> {
        Self::from_steel_with_codec(val, None)
    }

    pub fn from_steel_with_codec(
        val: &SteelVal,
        codec: Option<&dyn CustomValueCodec>,
    ) -> Result<Self, String> {
        Self::from_steel_inner(val, codec, 0)
    }

    fn from_steel_inner(
        val: &SteelVal,
        codec: Option<&dyn CustomValueCodec>,
        depth: usize,
    ) -> Result<Self, String> {
        if depth > MAX_DECODE_DEPTH {
            return Err("max encode nesting depth exceeded (possible cyclic value)".to_string());
        }
        if let Some(hook) = codec {
            if let Some(res) = hook.try_from_steel(val) {
                return res;
            }
        }
        match val {
            SteelVal::Void => Ok(NetValue::Nil),
            SteelVal::BoolV(b) => Ok(NetValue::Bool(*b)),
            SteelVal::IntV(i) => Ok(NetValue::Int(*i as i64)),
            SteelVal::NumV(f) => Ok(NetValue::Float(*f)),
            SteelVal::StringV(s) => Ok(NetValue::String(s.to_string())),
            SteelVal::SymbolV(s) => Ok(NetValue::Symbol(s.to_string())),
            SteelVal::ByteVector(bv) => {
                let len = steel::primitives::bytevectors::bytes_length(bv);
                let mut bytes = Vec::with_capacity(len);
                for i in 0..len {
                    match steel::primitives::bytevectors::bytes_ref(bv, i) {
                        Ok(SteelVal::IntV(b)) => bytes.push(b as u8),
                        Ok(other) => return Err(format!("unexpected byte value: {other:?}")),
                        Err(e) => return Err(format!("failed to read bytevector[{i}]: {e}")),
                    }
                }
                Ok(NetValue::Bytes(bytes))
            }
            SteelVal::ListV(list) => {
                let mut out = Vec::with_capacity(list.len());
                for item in list.iter() {
                    out.push(Self::from_steel_inner(item, codec, depth + 1)?);
                }
                Ok(NetValue::List(out))
            }
            SteelVal::VectorV(vec) => {
                let mut out = Vec::with_capacity(vec.len());
                for item in vec.iter() {
                    out.push(Self::from_steel_inner(item, codec, depth + 1)?);
                }
                Ok(NetValue::Vec(out))
            }
            SteelVal::MutableVector(mv) => {
                let guard = mv.get();
                let mut out = Vec::with_capacity(guard.len());
                for item in guard.iter() {
                    out.push(Self::from_steel_inner(item, codec, depth + 1)?);
                }
                Ok(NetValue::Vec(out))
            }
            SteelVal::HashMapV(map) => {
                let mut out = Vec::with_capacity(map.len());
                for (k, v) in map.iter() {
                    out.push((
                        Self::from_steel_inner(k, codec, depth + 1)?,
                        Self::from_steel_inner(v, codec, depth + 1)?,
                    ));
                }
                Ok(NetValue::Map(out))
            }
            SteelVal::Custom(_) => {
                if let Ok(packed) = NetPacked::as_ref(val) {
                    Ok(packed.0.clone())
                } else {
                    Err(format!("unsupported SteelVal for network codec: {val:?}"))
                }
            }
            other => Err(format!("unsupported SteelVal for network codec: {other:?}")),
        }
    }

    pub fn into_steel(self) -> steel::rvals::Result<SteelVal> {
        self.into_steel_with_codec(None)
    }

    pub fn into_steel_with_codec(
        self,
        codec: Option<&dyn CustomValueCodec>,
    ) -> steel::rvals::Result<SteelVal> {
        if let Some(hook) = codec {
            if let Some(res) = hook.try_into_steel(&self) {
                return res;
            }
        }
        match self {
            NetValue::Nil => Ok(SteelVal::Void),
            NetValue::Bool(b) => Ok(SteelVal::BoolV(b)),
            NetValue::Int(i) => Ok(SteelVal::IntV(i as isize)),
            NetValue::Float(f) => Ok(SteelVal::NumV(f)),
            NetValue::String(s) => Ok(SteelVal::StringV(SteelString::from(s))),
            NetValue::Symbol(s) => Ok(SteelVal::SymbolV(SteelString::from(s))),
            NetValue::Bytes(b) => Ok(SteelVal::ByteVector(SteelByteVector::new(b))),
            NetValue::List(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(item.into_steel_with_codec(codec)?);
                }
                Ok(SteelVal::ListV(out.into()))
            }
            NetValue::Vec(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(item.into_steel_with_codec(codec)?);
                }
                Ok(SteelVal::VectorV(SteelVector::from(steel::gc::Gc::new(
                    out.into_iter().collect(),
                ))))
            }
            NetValue::Map(entries) => {
                #[allow(clippy::mutable_key_type)]
                let mut map: HashMap<SteelVal, SteelVal> = HashMap::with_capacity(entries.len());
                for (k, v) in entries {
                    map.insert(
                        k.into_steel_with_codec(codec)?,
                        v.into_steel_with_codec(codec)?,
                    );
                }
                map.into_steelval()
            }
            // When no CustomValueCodec is registered (e.g. headless server),
            // keep compact math tags wrapped in `NetPacked` so forwarding them
            // preserves TAG_VEC2 / TAG_VEC3 / TAG_COLOR / TAG_RECT on the wire.
            NetValue::Vec2(_) | NetValue::Vec3(_) | NetValue::Color(_) | NetValue::Rect(_) => {
                NetPacked(self).into_steelval()
            }
        }
    }

    pub fn encode(&self, buf: &mut Vec<u8>) {
        match self {
            NetValue::Nil => buf.push(TAG_NIL),
            NetValue::Bool(false) => buf.push(TAG_FALSE),
            NetValue::Bool(true) => buf.push(TAG_TRUE),
            NetValue::Int(i) => {
                buf.push(TAG_INT);
                write_varint_i64(buf, *i);
            }
            NetValue::Float(f) => {
                buf.push(TAG_FLOAT);
                buf.extend_from_slice(&f.to_le_bytes());
            }
            NetValue::String(s) => {
                buf.push(TAG_STRING);
                write_bytes(buf, s.as_bytes());
            }
            NetValue::Symbol(s) => {
                buf.push(TAG_SYMBOL);
                write_bytes(buf, s.as_bytes());
            }
            NetValue::Bytes(b) => {
                buf.push(TAG_BYTES);
                write_bytes(buf, b);
            }
            NetValue::List(items) => {
                buf.push(TAG_LIST);
                write_varint_u64(buf, items.len() as u64);
                for item in items {
                    item.encode(buf);
                }
            }
            NetValue::Vec(items) => {
                buf.push(TAG_VEC);
                write_varint_u64(buf, items.len() as u64);
                for item in items {
                    item.encode(buf);
                }
            }
            NetValue::Map(entries) => {
                buf.push(TAG_MAP);
                write_varint_u64(buf, entries.len() as u64);
                for (k, v) in entries {
                    k.encode(buf);
                    v.encode(buf);
                }
            }
            NetValue::Vec2(v) => {
                buf.push(TAG_VEC2);
                for c in v {
                    buf.extend_from_slice(&c.to_le_bytes());
                }
            }
            NetValue::Vec3(v) => {
                buf.push(TAG_VEC3);
                for c in v {
                    buf.extend_from_slice(&c.to_le_bytes());
                }
            }
            NetValue::Color(v) => {
                buf.push(TAG_COLOR);
                for c in v {
                    buf.extend_from_slice(&c.to_le_bytes());
                }
            }
            NetValue::Rect(v) => {
                buf.push(TAG_RECT);
                for c in v {
                    buf.extend_from_slice(&c.to_le_bytes());
                }
            }
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(32);
        self.encode(&mut buf);
        buf
    }

    pub fn decode(data: &[u8]) -> Result<Self, String> {
        let mut cursor = Cursor::new(data);
        let val = Self::decode_from(&mut cursor, 0)?;
        if cursor.remaining() != 0 {
            return Err(format!(
                "trailing {} bytes after NetValue",
                cursor.remaining()
            ));
        }
        Ok(val)
    }

    pub(crate) fn decode_from(cursor: &mut Cursor<'_>, depth: usize) -> Result<Self, String> {
        if depth > MAX_DECODE_DEPTH {
            return Err("max decode nesting depth exceeded".to_string());
        }
        let tag = cursor.read_u8()?;
        match tag {
            TAG_NIL => Ok(NetValue::Nil),
            TAG_FALSE => Ok(NetValue::Bool(false)),
            TAG_TRUE => Ok(NetValue::Bool(true)),
            TAG_INT => Ok(NetValue::Int(cursor.read_varint_i64()?)),
            TAG_FLOAT => {
                let bytes = cursor.read_exact(8)?;
                let arr: [u8; 8] = bytes.try_into().unwrap();
                Ok(NetValue::Float(f64::from_le_bytes(arr)))
            }
            TAG_STRING => Ok(NetValue::String(cursor.read_string()?)),
            TAG_SYMBOL => Ok(NetValue::Symbol(cursor.read_string()?)),
            TAG_BYTES => Ok(NetValue::Bytes(cursor.read_bytes()?.to_vec())),
            TAG_LIST => {
                let len = cursor.read_collection_len()?;
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    items.push(Self::decode_from(cursor, depth + 1)?);
                }
                Ok(NetValue::List(items))
            }
            TAG_VEC => {
                let len = cursor.read_collection_len()?;
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    items.push(Self::decode_from(cursor, depth + 1)?);
                }
                Ok(NetValue::Vec(items))
            }
            TAG_MAP => {
                let len = cursor.read_collection_len()?;
                let mut entries = Vec::with_capacity(len);
                for _ in 0..len {
                    let k = Self::decode_from(cursor, depth + 1)?;
                    let v = Self::decode_from(cursor, depth + 1)?;
                    entries.push((k, v));
                }
                Ok(NetValue::Map(entries))
            }
            TAG_VEC2 => Ok(NetValue::Vec2([cursor.read_f32()?, cursor.read_f32()?])),
            TAG_VEC3 => Ok(NetValue::Vec3([
                cursor.read_f32()?,
                cursor.read_f32()?,
                cursor.read_f32()?,
            ])),
            TAG_COLOR => Ok(NetValue::Color([
                cursor.read_f32()?,
                cursor.read_f32()?,
                cursor.read_f32()?,
                cursor.read_f32()?,
            ])),
            TAG_RECT => Ok(NetValue::Rect([
                cursor.read_f32()?,
                cursor.read_f32()?,
                cursor.read_f32()?,
                cursor.read_f32()?,
            ])),
            other => Err(format!("unknown NetValue tag: 0x{other:02x}")),
        }
    }
}

pub(crate) fn f32_slice_to_steel_vector(vals: &[f32]) -> steel::rvals::Result<SteelVal> {
    let out: Vec<SteelVal> = vals.iter().map(|&v| SteelVal::NumV(v as f64)).collect();
    Ok(SteelVal::VectorV(SteelVector::from(steel::gc::Gc::new(
        out.into_iter().collect(),
    ))))
}

/// Extract a string from either a Steel string or symbol (convenient for slot/topic/key names).
pub fn steel_to_key(val: &SteelVal) -> steel::rvals::Result<String> {
    match val {
        SteelVal::StringV(s) | SteelVal::SymbolV(s) => Ok(s.to_string()),
        SteelVal::IntV(i) => Ok(i.to_string()),
        other => stop!(TypeMismatch => "expected string, symbol, or int key, got: {:?}", other),
    }
}

pub fn steel_to_u64(val: &SteelVal) -> steel::rvals::Result<u64> {
    match val {
        SteelVal::IntV(i) if *i >= 0 => Ok(*i as u64),
        SteelVal::NumV(f) if *f >= 0.0 && f.fract() == 0.0 => Ok(*f as u64),
        other => stop!(TypeMismatch => "expected non-negative integer, got: {:?}", other),
    }
}

pub fn steel_to_f64(val: &SteelVal) -> steel::rvals::Result<f64> {
    match val {
        SteelVal::NumV(f) => Ok(*f),
        SteelVal::IntV(i) => Ok(*i as f64),
        other => stop!(TypeMismatch => "expected number, got: {:?}", other),
    }
}

pub fn steel_to_f32(val: &SteelVal) -> steel::rvals::Result<f32> {
    Ok(steel_to_f64(val)? as f32)
}

impl FromSteelVal for NetValue {
    fn from_steelval(val: &SteelVal) -> steel::rvals::Result<Self> {
        NetValue::from_steel(val).map_err(|e| {
            steel::rerrs::SteelErr::new(steel::rerrs::ErrorKind::ConversionError, e)
        })
    }
}

impl IntoSteelVal for NetValue {
    fn into_steelval(self) -> steel::rvals::Result<SteelVal> {
        self.into_steel()
    }
}

// ---- Binary cursor & varint helpers ----

pub(crate) fn write_varint_u64(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

pub(crate) fn write_varint_i64(buf: &mut Vec<u8>, v: i64) {
    // ZigZag encoding
    let zz = ((v << 1) ^ (v >> 63)) as u64;
    write_varint_u64(buf, zz);
}

pub(crate) fn write_bytes(buf: &mut Vec<u8>, data: &[u8]) {
    write_varint_u64(buf, data.len() as u64);
    buf.extend_from_slice(data);
}

pub(crate) fn write_string(buf: &mut Vec<u8>, s: &str) {
    write_bytes(buf, s.as_bytes());
}

pub(crate) struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    pub fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    pub fn read_u8(&mut self) -> Result<u8, String> {
        if self.pos >= self.data.len() {
            return Err("unexpected EOF reading u8".to_string());
        }
        let b = self.data[self.pos];
        self.pos += 1;
        Ok(b)
    }

    pub fn read_exact(&mut self, n: usize) -> Result<&'a [u8], String> {
        if self.remaining() < n {
            return Err(format!(
                "unexpected EOF: need {n} bytes, have {}",
                self.remaining()
            ));
        }
        let slice = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(slice)
    }

    pub fn read_f32(&mut self) -> Result<f32, String> {
        let bytes = self.read_exact(4)?;
        let arr: [u8; 4] = bytes.try_into().unwrap();
        Ok(f32::from_le_bytes(arr))
    }

    pub fn read_varint_u64(&mut self) -> Result<u64, String> {
        let mut result: u64 = 0;
        let mut shift: u32 = 0;
        for _ in 0..10 {
            let b = self.read_u8()?;
            result |= ((b & 0x7F) as u64)
                .checked_shl(shift)
                .ok_or_else(|| "varint overflow".to_string())?;
            if (b & 0x80) == 0 {
                return Ok(result);
            }
            shift += 7;
        }
        Err("varint too long".to_string())
    }

    pub fn read_varint_i64(&mut self) -> Result<i64, String> {
        let zz = self.read_varint_u64()?;
        Ok(((zz >> 1) as i64) ^ -((zz & 1) as i64))
    }

    pub fn read_bytes(&mut self) -> Result<&'a [u8], String> {
        let len = self.read_varint_u64()? as usize;
        if len > MAX_BYTES_LEN {
            return Err(format!("byte length {len} exceeds limit {MAX_BYTES_LEN}"));
        }
        self.read_exact(len)
    }

    pub fn read_string(&mut self) -> Result<String, String> {
        let bytes = self.read_bytes()?;
        std::str::from_utf8(bytes)
            .map(|s| s.to_string())
            .map_err(|e| format!("invalid utf-8 string: {e}"))
    }

    pub fn read_collection_len(&mut self) -> Result<usize, String> {
        let len = self.read_varint_u64()? as usize;
        if len > MAX_COLLECTION_LEN {
            return Err(format!(
                "collection length {len} exceeds limit {MAX_COLLECTION_LEN}"
            ));
        }
        Ok(len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_nested_values() {
        let val = NetValue::Map(vec![
            (NetValue::Symbol("id".into()), NetValue::Int(-42)),
            (
                NetValue::Symbol("pos".into()),
                NetValue::Vec(vec![
                    NetValue::Float(1.5),
                    NetValue::Float(-2.25),
                    NetValue::Float(3.0),
                ]),
            ),
            (
                NetValue::Symbol("tags".into()),
                NetValue::List(vec![
                    NetValue::String("hero".into()),
                    NetValue::Bool(true),
                    NetValue::Nil,
                    NetValue::Bytes(vec![1, 2, 3, 255]),
                ]),
            ),
            (NetValue::Symbol("v2".into()), NetValue::Vec2([1.0, -2.5])),
            (
                NetValue::Symbol("v3".into()),
                NetValue::Vec3([3.0, 4.0, -5.5]),
            ),
            (
                NetValue::Symbol("col".into()),
                NetValue::Color([1.0, 0.5, 0.25, 1.0]),
            ),
            (
                NetValue::Symbol("rect".into()),
                NetValue::Rect([10.0, 20.0, 100.0, 50.0]),
            ),
        ]);

        let bytes = val.to_bytes();
        let decoded = NetValue::decode(&bytes).expect("decode should succeed");
        assert_eq!(val, decoded);

        // Verify compact wire sizes
        assert_eq!(NetValue::Vec2([1.0, 2.0]).to_bytes().len(), 1 + 8);
        assert_eq!(NetValue::Vec3([1.0, 2.0, 3.0]).to_bytes().len(), 1 + 12);
        assert_eq!(
            NetValue::Color([1.0, 1.0, 1.0, 1.0]).to_bytes().len(),
            1 + 16
        );
        assert_eq!(
            NetValue::Rect([0.0, 0.0, 10.0, 10.0]).to_bytes().len(),
            1 + 16
        );
    }
}
