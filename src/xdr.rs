use bytes::BytesMut;
use std::io;

/// Pads length to the next 4-byte boundary.
pub fn pad_len(len: usize) -> usize {
    (4 - (len % 4)) % 4
}

pub fn write_u32(buf: &mut BytesMut, value: u32) {
    buf.extend_from_slice(&value.to_be_bytes());
}

pub fn write_i32(buf: &mut BytesMut, value: i32) {
    buf.extend_from_slice(&value.to_be_bytes());
}

pub fn write_bool(buf: &mut BytesMut, value: bool) {
    write_u32(buf, if value { 1 } else { 0 });
}

pub fn write_string(buf: &mut BytesMut, value: &str) {
    let bytes = value.as_bytes();
    write_u32(buf, bytes.len() as u32);
    buf.extend_from_slice(bytes);
    buf.extend_from_slice(&vec![0u8; pad_len(bytes.len())]);
}

pub fn write_opaque(buf: &mut BytesMut, data: &[u8]) {
    write_u32(buf, data.len() as u32);
    buf.extend_from_slice(data);
    buf.extend_from_slice(&vec![0u8; pad_len(data.len())]);
}

pub struct XdrCursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> XdrCursor<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn ensure(&self, count: usize) -> io::Result<()> {
        if self.pos + count > self.data.len() {
            Err(io::Error::new(io::ErrorKind::UnexpectedEof, "truncated XDR payload"))
        } else {
            Ok(())
        }
    }

    pub fn read_u32(&mut self) -> io::Result<u32> {
        self.ensure(4)?;
        let val = u32::from_be_bytes(self.data[self.pos..self.pos + 4].try_into().unwrap());
        self.pos += 4;
        Ok(val)
    }

    pub fn read_bytes(&mut self) -> io::Result<Vec<u8>> {
        let len = self.read_u32()? as usize;
        self.ensure(len)?;
        let bytes = self.data[self.pos..self.pos + len].to_vec();
        self.pos += len;
        let pad = pad_len(len);
        self.ensure(pad)?;
        self.pos += pad;
        Ok(bytes)
    }

    pub fn remaining(&self) -> &'a [u8] {
        &self.data[self.pos..]
    }
}
