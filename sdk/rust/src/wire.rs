use std::io::{self, Read, Write};

pub const REQUEST: u16 = 1;
pub const REPLY: u16 = 2;
pub const NOTIFY: u16 = 3;
pub const READY: u16 = 6;
pub const PING: u16 = 7;
pub const PONG: u16 = 8;
const HEADER: usize = 48;
const MAX_FRAME: usize = 65536;
const SRC: u16 = 0x100;
const DST: u16 = 0x101;
const OP: u16 = 0x102;
const BODY: u16 = 0x103;
const ERROR: u16 = 0x104;
const TIMEOUT: u16 = 0x108;
const OPERATION_ID: u16 = 0x109;
const OPERATION_SOURCE: u16 = 0x10a;
const DEADLINE: u16 = 0x10b;

pub fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[derive(Default)]
pub struct Frame {
    pub kind: u16,
    pub id: u64,
    pub method: u32,
    pub stream_value: u32,
    pub destination: String,
    pub op: String,
    pub source: String,
    pub body: Vec<u8>,
    pub code: i32,
    pub timeout_ms: u32,
    pub operation_id: String,
    pub operation_source: String,
}

fn u16_at(buf: &[u8]) -> u16 {
    u16::from_be_bytes([buf[0], buf[1]])
}
fn u32_at(buf: &[u8]) -> u32 {
    u32::from_be_bytes(buf[..4].try_into().unwrap())
}
fn number(data: &[u8]) -> io::Result<u64> {
    Ok(u64::from_be_bytes(
        data.try_into()
            .map_err(|_| invalid("invalid integer length"))?,
    ))
}
fn text(data: &[u8], limit: usize) -> io::Result<String> {
    if data.is_empty() || data.len() > limit || data.contains(&0) {
        return Err(invalid("invalid text field"));
    }
    String::from_utf8(data.to_vec()).map_err(|_| invalid("invalid UTF-8"))
}

impl Frame {
    pub fn control(kind: u16) -> Self {
        Self {
            kind,
            ..Self::default()
        }
    }
    pub fn read(reader: &mut impl Read) -> io::Result<Self> {
        let mut h = [0; HEADER];
        reader.read_exact(&mut h)?;
        let start = u16_at(&h[6..]) as usize;
        let total = u32_at(&h[8..]) as usize;
        let flags = u16_at(&h[14..]);
        if &h[..4] != b"XBUS"
            || u16_at(&h[4..]) != 1
            || start < HEADER
            || total < start
            || total > MAX_FRAME
            || flags > 1
            || u32_at(&h[44..]) != 0
        {
            return Err(invalid("invalid frame header"));
        }
        let mut frame = Self {
            kind: u16_at(&h[12..]),
            id: number(&h[16..24])?,
            stream_value: u32_at(&h[32..]),
            method: u32_at(&h[36..]),
            ..Self::default()
        };
        let mut bytes = vec![0; total - HEADER];
        reader.read_exact(&mut bytes)?;
        let (ext, payload) = bytes.split_at(start - HEADER);
        frame.fields(ext, true)?;
        frame.fields(payload, false)?;
        if (frame.code != 0) != (flags == 1) {
            return Err(invalid("error flag mismatch"));
        }
        Ok(frame)
    }

    fn fields(&mut self, mut data: &[u8], extension: bool) -> io::Result<()> {
        let mut seen = 0u16;
        while !data.is_empty() {
            if data.len() < 4 {
                return Err(invalid("truncated TLV"));
            }
            let tag = u16_at(data);
            let size = u16_at(&data[2..]) as usize;
            if tag == 0 || size > data.len() - 4 {
                return Err(invalid("invalid TLV"));
            }
            let value = &data[4..4 + size];
            data = &data[4 + size..];
            if extension {
                continue;
            }
            if (SRC..=DEADLINE).contains(&tag) {
                let mask = 1 << (tag - SRC);
                if seen & mask != 0 {
                    return Err(invalid("duplicate TLV"));
                }
                seen |= mask;
            }
            match tag {
                3 | 4 | DEADLINE if size != 8 => return Err(invalid("invalid number")),
                5 if size != 1 => return Err(invalid("invalid boolean")),
                SRC => self.source = text(value, 64)?,
                DST => self.destination = text(value, 64)?,
                OP => self.op = text(value, 64)?,
                BODY => self.body = value.to_vec(),
                ERROR => {
                    self.code =
                        i32::try_from(number(value)? as i64).map_err(|_| invalid("invalid code"))?
                }
                TIMEOUT => {
                    self.timeout_ms =
                        u32::try_from(number(value)?).map_err(|_| invalid("invalid timeout"))?
                }
                OPERATION_ID => self.operation_id = text(value, 128)?,
                OPERATION_SOURCE => self.operation_source = text(value, 128)?,
                _ => {}
            }
        }
        Ok(())
    }

    pub fn response(id: u64, mut result: crate::Reply) -> Self {
        let limit = MAX_FRAME - HEADER - 4 - if result.code == 0 { 0 } else { 12 };
        if result.body.len() > limit {
            result = crate::Reply::error(crate::TOO_LARGE);
        } else if !crate::valid_json(&result.body) {
            result = crate::Reply::error(crate::INTERNAL);
        }
        Self {
            kind: REPLY,
            id,
            body: result.body,
            code: result.code,
            ..Self::default()
        }
    }

    pub fn send(&self, writer: &mut impl Write, seq: &mut u32) -> io::Result<()> {
        *seq = seq.wrapping_add(1);
        let mut bytes = vec![0; HEADER];
        bytes[..4].copy_from_slice(b"XBUS");
        bytes[4..6].copy_from_slice(&1u16.to_be_bytes());
        bytes[6..8].copy_from_slice(&(HEADER as u16).to_be_bytes());
        bytes[12..14].copy_from_slice(&self.kind.to_be_bytes());
        bytes[16..24].copy_from_slice(&self.id.to_be_bytes());
        bytes[32..36].copy_from_slice(&self.stream_value.to_be_bytes());
        bytes[40..44].copy_from_slice(&seq.to_be_bytes());
        fn field(bytes: &mut Vec<u8>, tag: u16, value: &[u8]) -> io::Result<()> {
            if !value.is_empty() {
                if bytes.len() + 4 + value.len() > MAX_FRAME {
                    return Err(invalid("frame too large"));
                }
                bytes.extend(tag.to_be_bytes());
                bytes.extend((value.len() as u16).to_be_bytes());
                bytes.extend(value);
            }
            Ok(())
        }
        field(&mut bytes, DST, self.destination.as_bytes())?;
        field(&mut bytes, OP, self.op.as_bytes())?;
        field(&mut bytes, BODY, &self.body)?;
        if self.code != 0 {
            bytes[15] = 1;
            field(&mut bytes, ERROR, &i64::from(self.code).to_be_bytes())?;
        }
        if self.timeout_ms != 0 {
            field(
                &mut bytes,
                TIMEOUT,
                &u64::from(self.timeout_ms).to_be_bytes(),
            )?;
        }
        let len = bytes.len() as u32;
        bytes[8..12].copy_from_slice(&len.to_be_bytes());
        writer.write_all(&bytes)
    }
}
