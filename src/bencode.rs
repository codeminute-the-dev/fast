//! Bencode: the encoding used by .torrent files, trackers, DHT and the
//! extension protocol.

use std::collections::BTreeMap;
use std::fmt;

#[derive(Clone, PartialEq, Eq)]
pub enum Value {
    Int(i64),
    Bytes(Vec<u8>),
    List(Vec<Value>),
    Dict(BTreeMap<Vec<u8>, Value>),
}

impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Int(i) => write!(f, "{i}"),
            Value::Bytes(b) => match std::str::from_utf8(b) {
                Ok(s) if s.chars().all(|c| !c.is_control()) => write!(f, "{s:?}"),
                _ => write!(f, "<{} bytes>", b.len()),
            },
            Value::List(l) => f.debug_list().entries(l).finish(),
            Value::Dict(d) => {
                let mut m = f.debug_map();
                for (k, v) in d {
                    m.entry(&String::from_utf8_lossy(k), v);
                }
                m.finish()
            }
        }
    }
}

#[derive(Debug)]
pub struct DecodeError(pub &'static str);

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "bencode: {}", self.0)
    }
}
impl std::error::Error for DecodeError {}

const MAX_DEPTH: usize = 64;

pub struct Decoder<'a> {
    buf: &'a [u8],
    pub pos: usize,
    /// When set, records the byte span of the value stored under this key
    /// in the top level dictionary (used to hash the raw "info" dict).
    capture_key: Option<&'a [u8]>,
    pub captured: Option<(usize, usize)>,
}

impl<'a> Decoder<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Decoder { buf, pos: 0, capture_key: None, captured: None }
    }

    pub fn capturing(buf: &'a [u8], key: &'a [u8]) -> Self {
        Decoder { buf, pos: 0, capture_key: Some(key), captured: None }
    }

    fn peek(&self) -> Result<u8, DecodeError> {
        self.buf.get(self.pos).copied().ok_or(DecodeError("unexpected end"))
    }

    fn read_int_until(&mut self, end: u8) -> Result<i64, DecodeError> {
        let start = self.pos;
        while self.peek()? != end {
            self.pos += 1;
            if self.pos - start > 20 {
                return Err(DecodeError("integer too long"));
            }
        }
        let s = std::str::from_utf8(&self.buf[start..self.pos]).map_err(|_| DecodeError("bad integer"))?;
        self.pos += 1;
        s.parse::<i64>().map_err(|_| DecodeError("bad integer"))
    }

    fn bytes(&mut self) -> Result<Vec<u8>, DecodeError> {
        let len = self.read_int_until(b':')?;
        if len < 0 {
            return Err(DecodeError("negative string length"));
        }
        let len = len as usize;
        if self.buf.len() - self.pos < len {
            return Err(DecodeError("string runs past end"));
        }
        let v = self.buf[self.pos..self.pos + len].to_vec();
        self.pos += len;
        Ok(v)
    }

    pub fn value(&mut self) -> Result<Value, DecodeError> {
        self.value_at(0)
    }

    fn value_at(&mut self, depth: usize) -> Result<Value, DecodeError> {
        if depth > MAX_DEPTH {
            return Err(DecodeError("nested too deeply"));
        }
        match self.peek()? {
            b'i' => {
                self.pos += 1;
                Ok(Value::Int(self.read_int_until(b'e')?))
            }
            b'l' => {
                self.pos += 1;
                let mut items = Vec::new();
                while self.peek()? != b'e' {
                    items.push(self.value_at(depth + 1)?);
                }
                self.pos += 1;
                Ok(Value::List(items))
            }
            b'd' => {
                self.pos += 1;
                let mut map = BTreeMap::new();
                while self.peek()? != b'e' {
                    let key = self.bytes()?;
                    let start = self.pos;
                    let v = self.value_at(depth + 1)?;
                    if depth == 0 && self.capture_key == Some(key.as_slice()) {
                        self.captured = Some((start, self.pos));
                    }
                    map.insert(key, v);
                }
                self.pos += 1;
                Ok(Value::Dict(map))
            }
            b'0'..=b'9' => Ok(Value::Bytes(self.bytes()?)),
            _ => Err(DecodeError("unexpected byte")),
        }
    }
}

/// Decode one complete value; trailing bytes are an error.
pub fn decode(buf: &[u8]) -> Result<Value, DecodeError> {
    let mut d = Decoder::new(buf);
    let v = d.value()?;
    if d.pos != buf.len() {
        return Err(DecodeError("trailing data"));
    }
    Ok(v)
}

/// Decode one value from the start of `buf`, returning it and the bytes used.
pub fn decode_prefix(buf: &[u8]) -> Result<(Value, usize), DecodeError> {
    let mut d = Decoder::new(buf);
    let v = d.value()?;
    Ok((v, d.pos))
}

pub fn encode(v: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    encode_into(v, &mut out);
    out
}

pub fn encode_into(v: &Value, out: &mut Vec<u8>) {
    match v {
        Value::Int(i) => {
            out.push(b'i');
            out.extend_from_slice(i.to_string().as_bytes());
            out.push(b'e');
        }
        Value::Bytes(b) => {
            out.extend_from_slice(b.len().to_string().as_bytes());
            out.push(b':');
            out.extend_from_slice(b);
        }
        Value::List(l) => {
            out.push(b'l');
            for item in l {
                encode_into(item, out);
            }
            out.push(b'e');
        }
        Value::Dict(d) => {
            out.push(b'd');
            for (k, v) in d {
                encode_into(&Value::Bytes(k.clone()), out);
                encode_into(v, out);
            }
            out.push(b'e');
        }
    }
}

impl Value {
    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Value::Dict(d) => d.get(key.as_bytes()),
            _ => None,
        }
    }
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i),
            _ => None,
        }
    }
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Bytes(b) => Some(b),
            _ => None,
        }
    }
    pub fn as_str(&self) -> Option<&str> {
        self.as_bytes().and_then(|b| std::str::from_utf8(b).ok())
    }
    pub fn as_list(&self) -> Option<&[Value]> {
        match self {
            Value::List(l) => Some(l),
            _ => None,
        }
    }
    pub fn int(&self, key: &str) -> Option<i64> {
        self.get(key).and_then(Value::as_int)
    }
    pub fn bytes(&self, key: &str) -> Option<&[u8]> {
        self.get(key).and_then(Value::as_bytes)
    }
    pub fn str(&self, key: &str) -> Option<&str> {
        self.get(key).and_then(Value::as_str)
    }
}

/// Small builder for dictionaries: `dict().put("a", 1).put("b", "x").into()`.
#[derive(Default)]
pub struct DictBuilder(BTreeMap<Vec<u8>, Value>);

pub fn dict() -> DictBuilder {
    DictBuilder::default()
}

impl DictBuilder {
    pub fn put(mut self, k: &str, v: impl Into<Value>) -> Self {
        self.0.insert(k.as_bytes().to_vec(), v.into());
        self
    }
    pub fn build(self) -> Value {
        Value::Dict(self.0)
    }
}

impl From<DictBuilder> for Value {
    fn from(d: DictBuilder) -> Value {
        Value::Dict(d.0)
    }
}
impl From<i64> for Value {
    fn from(i: i64) -> Value {
        Value::Int(i)
    }
}
impl From<u32> for Value {
    fn from(i: u32) -> Value {
        Value::Int(i as i64)
    }
}
impl From<u16> for Value {
    fn from(i: u16) -> Value {
        Value::Int(i as i64)
    }
}
impl From<usize> for Value {
    fn from(i: usize) -> Value {
        Value::Int(i as i64)
    }
}
impl From<u64> for Value {
    fn from(i: u64) -> Value {
        Value::Int(i as i64)
    }
}
impl From<&str> for Value {
    fn from(s: &str) -> Value {
        Value::Bytes(s.as_bytes().to_vec())
    }
}
impl From<String> for Value {
    fn from(s: String) -> Value {
        Value::Bytes(s.into_bytes())
    }
}
impl From<Vec<u8>> for Value {
    fn from(b: Vec<u8>) -> Value {
        Value::Bytes(b)
    }
}
impl From<&[u8]> for Value {
    fn from(b: &[u8]) -> Value {
        Value::Bytes(b.to_vec())
    }
}
impl From<Vec<Value>> for Value {
    fn from(l: Vec<Value>) -> Value {
        Value::List(l)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let src = b"d3:bar4:spam3:fooi42e4:listli1ei-2e1:xee";
        let v = decode(src).unwrap();
        assert_eq!(v.int("foo"), Some(42));
        assert_eq!(v.str("bar"), Some("spam"));
        assert_eq!(encode(&v), src.to_vec());
    }

    #[test]
    fn capture_info_span() {
        let src = b"d8:announce3:url4:infod4:name1:aee";
        let mut d = Decoder::capturing(src, b"info");
        d.value().unwrap();
        let (s, e) = d.captured.unwrap();
        assert_eq!(&src[s..e], b"d4:name1:ae");
    }

    #[test]
    fn rejects_garbage() {
        assert!(decode(b"i12").is_err());
        assert!(decode(b"5:abc").is_err());
        assert!(decode(b"x").is_err());
        assert!(decode(b"i1ei2e").is_err());
        let deep = "l".repeat(200) + &"e".repeat(200);
        assert!(decode(deep.as_bytes()).is_err());
    }
}
