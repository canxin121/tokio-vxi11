use crate::portmapper::{Mapping, PortMapperClient};
use crate::rpc::{RpcClient, RpcError};
use crate::xdr::{XdrCursor, write_bool, write_i32, write_opaque, write_string, write_u32};
use bytes::BytesMut;
use std::{
    io,
    ops::Range,
    sync::atomic::{AtomicU32, Ordering},
    time::Duration,
};
use tokio::{net::lookup_host, time::timeout};

const DEVICE_CORE: u32 = 0x0607AF;
const DEVICE_CORE_VERSION: u32 = 1;

const CREATE_LINK: u32 = 10;
const DEVICE_WRITE: u32 = 11;
const DEVICE_READ: u32 = 12;
const DEVICE_READSTB: u32 = 13;
const DEVICE_TRIGGER: u32 = 14;
const DEVICE_CLEAR: u32 = 15;
const DEVICE_REMOTE: u32 = 16;
const DEVICE_LOCAL: u32 = 17;
const DESTROY_LINK: u32 = 23;

const OP_FLAG_END: u32 = 8;
const RX_CHR: u32 = 2;
const RX_END: u32 = 4;

// Several instruments advertise very large receive sizes.  Capping individual
// RPC records keeps allocations bounded while still honoring smaller device
// limits.  This is the same upper bound used by python-vxi11 and async-vxi11.
const MAX_RECV_SIZE_CAP: u32 = 1024 * 1024;
const MAX_READ_CHUNK: u32 = 1024 * 1024;
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, thiserror::Error, PartialEq, Eq)]
#[repr(u32)]
pub enum DeviceErrorCode {
    #[error("no error")]
    NoError = 0,
    #[error("syntax error")]
    SyntaxError = 1,
    #[error("device not accessible")]
    DeviceNotAccessible = 3,
    #[error("invalid link identifier")]
    InvalidLinkIdentifier = 4,
    #[error("parameter error")]
    ParameterError = 5,
    #[error("channel not established")]
    ChannelNotEstablished = 6,
    #[error("operation not supported")]
    OperationNotSupported = 8,
    #[error("out of resources")]
    OutOfResources = 9,
    #[error("device locked by another link")]
    DeviceLocked = 11,
    #[error("no lock held by this link")]
    NoLockHeld = 12,
    #[error("IO timeout")]
    IoTimeout = 15,
    #[error("IO error")]
    IoError = 17,
    #[error("invalid address")]
    InvalidAddress = 21,
    #[error("abort")]
    Abort = 23,
    #[error("channel already established")]
    ChannelAlreadyEstablished = 29,
    #[error("reserved error {0}")]
    Reserved(u32),
}

impl From<u32> for DeviceErrorCode {
    fn from(value: u32) -> Self {
        match value {
            0 => DeviceErrorCode::NoError,
            1 => DeviceErrorCode::SyntaxError,
            3 => DeviceErrorCode::DeviceNotAccessible,
            4 => DeviceErrorCode::InvalidLinkIdentifier,
            5 => DeviceErrorCode::ParameterError,
            6 => DeviceErrorCode::ChannelNotEstablished,
            8 => DeviceErrorCode::OperationNotSupported,
            9 => DeviceErrorCode::OutOfResources,
            11 => DeviceErrorCode::DeviceLocked,
            12 => DeviceErrorCode::NoLockHeld,
            15 => DeviceErrorCode::IoTimeout,
            17 => DeviceErrorCode::IoError,
            21 => DeviceErrorCode::InvalidAddress,
            23 => DeviceErrorCode::Abort,
            29 => DeviceErrorCode::ChannelAlreadyEstablished,
            x => DeviceErrorCode::Reserved(x),
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub enum DeviceError {
    #[error("rpc error: {0}")]
    Rpc(#[from] RpcError),
    #[error("device error: {0}")]
    Device(DeviceErrorCode),
    #[error("protocol error: {0}")]
    Protocol(&'static str),
    #[error("device accepted only {actual} of {expected} bytes")]
    IncompleteWrite { expected: u32, actual: u32 },
    #[error("device response exceeded the caller's {limit}-byte limit")]
    ResponseTooLarge { limit: u32 },
    #[error("io error: {0}")]
    Io(#[from] io::Error),
}

pub type DeviceResult<T> = Result<T, DeviceError>;

impl DeviceErrorCode {
    fn ensure_ok(self) -> DeviceResult<()> {
        if self == DeviceErrorCode::NoError {
            Ok(())
        } else {
            Err(DeviceError::Device(self))
        }
    }
}

pub struct DeviceClient {
    rpc: Option<RpcClient>,
    link_id: u32,
    max_recv_size: u32,
    io_timeout_ms: u32,
    io_incomplete: bool,
}

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);
static NEXT_CLIENT_ID: AtomicU32 = AtomicU32::new(0x1234);

impl DeviceClient {
    /// Maximum DEVICE_WRITE data chunk accepted by the instrument for this
    /// link, after applying the client's defensive cap.
    pub fn max_recv_size(&self) -> u32 {
        self.max_recv_size
    }

    pub async fn connect(host: &str, device: &str) -> DeviceResult<Self> {
        Self::connect_with_timeout(host, device, DEFAULT_TIMEOUT).await
    }

    pub async fn connect_with_timeout(
        host: &str,
        device: &str,
        overall_timeout: Duration,
    ) -> DeviceResult<Self> {
        let connect_timeout_ms = duration_to_vxi11_millis(overall_timeout)?;
        let mut pm = PortMapperClient::connect_with_timeout(host, overall_timeout).await?;
        let port = pm
            .get_port(Mapping::tcp(DEVICE_CORE, DEVICE_CORE_VERSION))
            .await?;

        let mut addrs = timeout(overall_timeout, lookup_host((host, port)))
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "device DNS lookup timed out")
            })??;
        let addr = addrs.next().ok_or_else(|| io::Error::other("no address"))?;
        let mut rpc = RpcClient::connect(
            addr,
            DEVICE_CORE,
            DEVICE_CORE_VERSION,
            overall_timeout,
            overall_timeout,
        )
        .await?;

        let mut payload = BytesMut::with_capacity(64);
        write_i32(
            &mut payload,
            NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed) as i32,
        ); // client id
        write_bool(&mut payload, false); // lock device
        write_u32(&mut payload, connect_timeout_ms); // create-link lock timeout
        write_string(&mut payload, device);

        let reply = rpc.call(CREATE_LINK, &payload).await?;
        let mut cursor = XdrCursor::new(&reply);
        DeviceErrorCode::from(cursor.read_u32()?).ensure_ok()?;
        let link_id = cursor.read_u32()?;
        cursor.read_u32()?; // abort port
        let max_recv_size = cursor.read_u32()?.min(MAX_RECV_SIZE_CAP);
        if max_recv_size == 0 {
            return Err(DeviceError::Protocol(
                "create-link returned a zero max receive size",
            ));
        }

        // The connection deadline only covers discovery, TCP setup, and
        // create-link. Subsequent calls use their own independently mutable
        // operation/I/O timeout.
        rpc.set_rpc_timeout(DEFAULT_IO_TIMEOUT)?;

        Ok(Self {
            rpc: Some(rpc),
            link_id,
            max_recv_size,
            io_timeout_ms: duration_to_vxi11_millis(DEFAULT_IO_TIMEOUT)?,
            io_incomplete: false,
        })
    }

    /// Set the timeout for subsequent VXI-11 device operations.
    ///
    /// The same value is applied both to the local RPC stream idle deadline
    /// and to the protocol-level `io_timeout`/`lock_timeout` fields sent to
    /// the instrument. Sub-millisecond values are rounded up so a non-zero
    /// Rust duration can never become a zero (infinite on some servers)
    /// VXI-11 timeout.
    pub fn set_io_timeout(&mut self, io_timeout: Duration) -> DeviceResult<()> {
        let io_timeout_ms = duration_to_vxi11_millis(io_timeout)?;
        self.rpc()?.set_rpc_timeout(io_timeout)?;
        self.io_timeout_ms = io_timeout_ms;
        Ok(())
    }

    fn rpc(&mut self) -> DeviceResult<&mut RpcClient> {
        self.rpc
            .as_mut()
            .ok_or(DeviceError::Protocol("client already closed"))
    }

    pub async fn close(&mut self) -> DeviceResult<()> {
        if let Some(mut rpc) = self.rpc.take() {
            let mut payload = BytesMut::with_capacity(4);
            write_u32(&mut payload, self.link_id);
            let reply = rpc.call(DESTROY_LINK, &payload).await?;
            let mut cursor = XdrCursor::new(&reply);
            DeviceErrorCode::from(cursor.read_u32()?).ensure_ok()?;
        }
        Ok(())
    }

    /// Write one complete VXI-11 device message.
    ///
    /// Data is split at the `maxRecvSize` negotiated by create-link, and END
    /// is set only on the final block. If this future is cancelled or any
    /// block fails, the client must be closed/reconnected before reuse.
    pub async fn write(&mut self, data: &[u8]) -> DeviceResult<u32> {
        self.ensure_no_incomplete_io()?;
        let total_len = u32::try_from(data.len())
            .map_err(|_| DeviceError::Protocol("write is larger than u32::MAX"))?;

        // Keep the whole multi-block VXI-11 message cancellation-safe. If the
        // future is dropped between chunks, later operations must reconnect.
        self.io_incomplete = true;

        // Even an empty write is a complete VXI-11 message and must carry END.
        if data.is_empty() {
            self.write_chunk(data, true).await?;
            self.io_incomplete = false;
            return Ok(0);
        }

        let mut offset = 0;
        while offset < data.len() {
            let (range, is_last) = write_chunk_range(data.len(), offset, self.max_recv_size);
            let chunk_len = u32::try_from(range.len())
                .map_err(|_| DeviceError::Protocol("write chunk is larger than u32::MAX"))?;
            let written = self.write_chunk(&data[range.clone()], is_last).await?;
            if written != chunk_len {
                return Err(DeviceError::IncompleteWrite {
                    expected: chunk_len,
                    actual: written,
                });
            }
            offset = range.end;
        }

        self.io_incomplete = false;
        Ok(total_len)
    }

    async fn write_chunk(&mut self, data: &[u8], is_last: bool) -> DeviceResult<u32> {
        let mut payload = BytesMut::with_capacity(32 + data.len());
        write_u32(&mut payload, self.link_id);
        write_u32(&mut payload, self.io_timeout_ms); // io timeout
        write_u32(&mut payload, self.io_timeout_ms); // lock timeout
        // Only the final block completes the VXI-11 message.  Marking every
        // block END makes an arbitrary-wave upload look like many independent
        // (and mostly malformed) SCPI commands to the instrument.
        write_u32(&mut payload, if is_last { OP_FLAG_END } else { 0 });
        write_opaque(&mut payload, data);

        let reply = self.rpc()?.call(DEVICE_WRITE, &payload).await?;
        let mut cursor = XdrCursor::new(&reply);
        DeviceErrorCode::from(cursor.read_u32()?).ensure_ok()?;
        Ok(cursor.read_u32()?)
    }

    /// Read one complete VXI-11 device response, up to `max_len` total bytes.
    ///
    /// Multiple device-read calls are issued until RX_END/RX_CHR. A response
    /// larger than `max_len` is drained before `ResponseTooLarge` is returned,
    /// preserving transaction alignment. A failed/cancelled partial read
    /// makes the client non-reusable.
    pub async fn read(&mut self, max_len: u32) -> DeviceResult<Vec<u8>> {
        self.ensure_no_incomplete_io()?;
        if max_len == 0 {
            return Err(DeviceError::Protocol(
                "read limit must be greater than zero",
            ));
        }

        let request_size = max_len.min(MAX_READ_CHUNK);
        let mut result = Vec::new();
        let mut received = 0_u64;
        let mut overflowed = false;
        // Leave this set on error or cancellation. A partial VXI-11 response
        // must never be mistaken for the reply to a later command.
        self.io_incomplete = true;

        loop {
            let mut payload = BytesMut::with_capacity(32);
            write_u32(&mut payload, self.link_id);
            write_u32(&mut payload, request_size);
            write_u32(&mut payload, self.io_timeout_ms);
            write_u32(&mut payload, self.io_timeout_ms);
            write_u32(&mut payload, 0);
            write_u32(&mut payload, 0); // term char

            let reply = self.rpc()?.call(DEVICE_READ, &payload).await?;
            let mut cursor = XdrCursor::new(&reply);
            DeviceErrorCode::from(cursor.read_u32()?).ensure_ok()?;
            let reason = cursor.read_u32()?;
            let data = cursor.read_bytes()?;

            received = received
                .checked_add(data.len() as u64)
                .ok_or(DeviceError::Protocol("device response length overflow"))?;
            if received <= u64::from(max_len) {
                result.extend_from_slice(&data);
            } else {
                // Keep draining until END/CHR so a too-large response cannot be
                // mistaken for the next query's reply and desynchronize SCPI.
                overflowed = true;
            }

            if reason & (RX_END | RX_CHR) != 0 {
                self.io_incomplete = false;
                break;
            }
            if data.is_empty() {
                return Err(DeviceError::Protocol(
                    "device returned no data without an END/CHR read reason",
                ));
            }
        }

        if overflowed {
            Err(DeviceError::ResponseTooLarge { limit: max_len })
        } else {
            Ok(result)
        }
    }

    pub async fn read_stb(&mut self) -> DeviceResult<u8> {
        self.ensure_no_incomplete_io()?;
        let mut payload = BytesMut::with_capacity(16);
        write_u32(&mut payload, self.link_id);
        write_u32(&mut payload, 0);
        write_u32(&mut payload, self.io_timeout_ms);
        write_u32(&mut payload, self.io_timeout_ms);
        let reply = self.rpc()?.call(DEVICE_READSTB, &payload).await?;
        let mut cursor = XdrCursor::new(&reply);
        DeviceErrorCode::from(cursor.read_u32()?).ensure_ok()?;
        Ok(cursor.read_u32()? as u8)
    }

    pub async fn trigger(&mut self) -> DeviceResult<()> {
        self.generic_command(DEVICE_TRIGGER).await
    }

    pub async fn clear(&mut self) -> DeviceResult<()> {
        self.generic_command(DEVICE_CLEAR).await
    }

    pub async fn remote(&mut self) -> DeviceResult<()> {
        self.generic_command(DEVICE_REMOTE).await
    }

    pub async fn local(&mut self) -> DeviceResult<()> {
        self.generic_command(DEVICE_LOCAL).await
    }

    async fn generic_command(&mut self, procedure: u32) -> DeviceResult<()> {
        self.ensure_no_incomplete_io()?;
        let mut payload = BytesMut::with_capacity(16);
        write_u32(&mut payload, self.link_id);
        write_u32(&mut payload, 0); // flags
        write_u32(&mut payload, self.io_timeout_ms); // lock timeout
        write_u32(&mut payload, self.io_timeout_ms); // io timeout
        let reply = self.rpc()?.call(procedure, &payload).await?;
        let mut cursor = XdrCursor::new(&reply);
        DeviceErrorCode::from(cursor.read_u32()?).ensure_ok()?;
        Ok(())
    }

    fn ensure_no_incomplete_io(&self) -> DeviceResult<()> {
        if self.io_incomplete {
            Err(DeviceError::Protocol(
                "a previous write/read failed or was cancelled before END; reconnect before issuing another operation",
            ))
        } else {
            Ok(())
        }
    }
}

impl Drop for DeviceClient {
    fn drop(&mut self) {
        if let Some(mut rpc) = self.rpc.take() {
            let link = self.link_id;
            let Ok(handle) = tokio::runtime::Handle::try_current() else {
                return;
            };
            handle.spawn(async move {
                let mut payload = BytesMut::with_capacity(4);
                write_u32(&mut payload, link);
                let _ = rpc.call(DESTROY_LINK, &payload).await;
            });
        }
    }
}

fn write_chunk_range(total_len: usize, offset: usize, max_recv_size: u32) -> (Range<usize>, bool) {
    let end = offset.saturating_add(max_recv_size as usize).min(total_len);
    (offset..end, end == total_len)
}

fn duration_to_vxi11_millis(value: Duration) -> DeviceResult<u32> {
    if value.is_zero() {
        return Err(DeviceError::Protocol(
            "VXI-11 I/O timeout must be greater than zero",
        ));
    }

    let millis = value.as_millis();
    let rounded_millis = if value.subsec_nanos().is_multiple_of(1_000_000) {
        millis
    } else {
        millis
            .checked_add(1)
            .ok_or(DeviceError::Protocol("VXI-11 I/O timeout is too large"))?
    };
    u32::try_from(rounded_millis)
        .map_err(|_| DeviceError::Protocol("VXI-11 I/O timeout exceeds u32 milliseconds"))
}

#[cfg(test)]
mod tests {
    use super::{
        DEVICE_READ, DEVICE_READSTB, DEVICE_TRIGGER, DEVICE_WRITE, DeviceClient, DeviceError,
        duration_to_vxi11_millis, write_chunk_range,
    };
    use crate::rpc::RpcClient;
    use crate::xdr::{write_opaque, write_u32};
    use bytes::BytesMut;
    use std::net::SocketAddr;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    async fn read_rpc_call(stream: &mut TcpStream) -> (u32, u32, Vec<u8>) {
        let mut header = [0_u8; 4];
        stream.read_exact(&mut header).await.unwrap();
        let marker = u32::from_be_bytes(header);
        assert_ne!(
            marker & 0x8000_0000,
            0,
            "test client sends one RPC fragment"
        );
        let mut body = vec![0_u8; (marker & 0x7fff_ffff) as usize];
        stream.read_exact(&mut body).await.unwrap();
        assert!(body.len() >= 40);
        let xid = u32::from_be_bytes(body[0..4].try_into().unwrap());
        let procedure = u32::from_be_bytes(body[20..24].try_into().unwrap());
        (xid, procedure, body[40..].to_vec())
    }

    async fn send_rpc_reply(stream: &mut TcpStream, xid: u32, result: &[u8]) {
        let mut body = BytesMut::new();
        write_u32(&mut body, xid);
        write_u32(&mut body, 1); // REPLY
        write_u32(&mut body, 0); // MSG_ACCEPTED
        write_u32(&mut body, 0); // verifier flavor
        write_u32(&mut body, 0); // verifier length
        write_u32(&mut body, 0); // SUCCESS
        body.extend_from_slice(result);

        let mut header = BytesMut::new();
        write_u32(&mut header, 0x8000_0000 | body.len() as u32);
        stream.write_all(&header).await.unwrap();
        stream.write_all(&body).await.unwrap();
    }

    async fn connect_test_rpc_with_timeout(
        address: SocketAddr,
        rpc_timeout: Duration,
    ) -> RpcClient {
        RpcClient::connect(address, 0x0607AF, 1, rpc_timeout, Duration::from_secs(1))
            .await
            .unwrap()
    }

    async fn connect_test_rpc(address: SocketAddr) -> RpcClient {
        connect_test_rpc_with_timeout(address, Duration::from_secs(1)).await
    }

    fn test_client(rpc: RpcClient, max_recv_size: u32) -> DeviceClient {
        DeviceClient {
            rpc: Some(rpc),
            link_id: 7,
            max_recv_size,
            io_timeout_ms: 10_000,
            io_incomplete: false,
        }
    }

    #[test]
    fn vxi11_timeout_conversion_rounds_up_and_rejects_invalid_values() {
        assert!(matches!(
            duration_to_vxi11_millis(Duration::ZERO),
            Err(DeviceError::Protocol(_))
        ));
        assert_eq!(
            duration_to_vxi11_millis(Duration::from_nanos(1)).unwrap(),
            1
        );
        assert_eq!(
            duration_to_vxi11_millis(Duration::from_millis(1)).unwrap(),
            1
        );
        assert_eq!(
            duration_to_vxi11_millis(Duration::from_millis(1) + Duration::from_nanos(1)).unwrap(),
            2
        );
        assert_eq!(
            duration_to_vxi11_millis(Duration::from_millis(u64::from(u32::MAX))).unwrap(),
            u32::MAX
        );
        assert!(matches!(
            duration_to_vxi11_millis(Duration::from_millis(u64::from(u32::MAX) + 1)),
            Err(DeviceError::Protocol(_))
        ));
    }

    #[tokio::test]
    async fn operation_timeout_updates_rpc_deadline_and_all_wire_timeout_fields() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();

            let (xid, procedure, payload) = read_rpc_call(&mut stream).await;
            assert_eq!(procedure, DEVICE_WRITE);
            assert_eq!(u32::from_be_bytes(payload[4..8].try_into().unwrap()), 100);
            assert_eq!(u32::from_be_bytes(payload[8..12].try_into().unwrap()), 100);
            // This delay exceeds the RPC client's original 5 ms timeout. The
            // reply succeeds only if set_io_timeout updated the RPC deadline.
            tokio::time::sleep(Duration::from_millis(20)).await;
            let mut result = BytesMut::new();
            write_u32(&mut result, 0);
            write_u32(&mut result, 1);
            send_rpc_reply(&mut stream, xid, &result).await;

            let (xid, procedure, payload) = read_rpc_call(&mut stream).await;
            assert_eq!(procedure, DEVICE_READ);
            assert_eq!(u32::from_be_bytes(payload[8..12].try_into().unwrap()), 100);
            assert_eq!(u32::from_be_bytes(payload[12..16].try_into().unwrap()), 100);
            let mut result = BytesMut::new();
            write_u32(&mut result, 0);
            write_u32(&mut result, 4); // RX_END
            write_opaque(&mut result, b"ok");
            send_rpc_reply(&mut stream, xid, &result).await;

            let (xid, procedure, payload) = read_rpc_call(&mut stream).await;
            assert_eq!(procedure, DEVICE_READSTB);
            assert_eq!(u32::from_be_bytes(payload[8..12].try_into().unwrap()), 100);
            assert_eq!(u32::from_be_bytes(payload[12..16].try_into().unwrap()), 100);
            let mut result = BytesMut::new();
            write_u32(&mut result, 0);
            write_u32(&mut result, 0x5a);
            send_rpc_reply(&mut stream, xid, &result).await;

            let (xid, procedure, payload) = read_rpc_call(&mut stream).await;
            assert_eq!(procedure, DEVICE_TRIGGER);
            assert_eq!(u32::from_be_bytes(payload[8..12].try_into().unwrap()), 100);
            assert_eq!(u32::from_be_bytes(payload[12..16].try_into().unwrap()), 100);
            let mut result = BytesMut::new();
            write_u32(&mut result, 0);
            send_rpc_reply(&mut stream, xid, &result).await;
        });

        let rpc = connect_test_rpc_with_timeout(address, Duration::from_millis(5)).await;
        let mut client = test_client(rpc, 4);
        client.set_io_timeout(Duration::from_millis(100)).unwrap();
        assert_eq!(client.write(b"x").await.unwrap(), 1);
        assert_eq!(client.read(16).await.unwrap(), b"ok");
        assert_eq!(client.read_stb().await.unwrap(), 0x5a);
        client.trigger().await.unwrap();
        client.rpc.take();
        server.await.unwrap();
    }

    #[test]
    fn write_chunks_mark_only_the_final_block_as_last() {
        let (first, first_is_last) = write_chunk_range(10, 0, 4);
        let (second, second_is_last) = write_chunk_range(10, first.end, 4);
        let (third, third_is_last) = write_chunk_range(10, second.end, 4);

        assert_eq!(first, 0..4);
        assert!(!first_is_last);
        assert_eq!(second, 4..8);
        assert!(!second_is_last);
        assert_eq!(third, 8..10);
        assert!(third_is_last);
    }

    #[test]
    fn a_short_write_is_one_final_block() {
        let (range, is_last) = write_chunk_range(3, 0, 1024);
        assert_eq!(range, 0..3);
        assert!(is_last);
    }

    #[tokio::test]
    async fn device_write_uses_negotiated_chunks_and_end_only_on_last_rpc() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut calls = Vec::new();
            for _ in 0..3 {
                let (xid, procedure, payload) = read_rpc_call(&mut stream).await;
                assert_eq!(procedure, DEVICE_WRITE);
                let flags = u32::from_be_bytes(payload[12..16].try_into().unwrap());
                let len = u32::from_be_bytes(payload[16..20].try_into().unwrap()) as usize;
                let data = payload[20..20 + len].to_vec();
                calls.push((flags, data.clone()));

                let mut result = BytesMut::new();
                write_u32(&mut result, 0); // device error
                write_u32(&mut result, len as u32);
                send_rpc_reply(&mut stream, xid, &result).await;
            }
            calls
        });

        let rpc = connect_test_rpc(address).await;
        let mut client = test_client(rpc, 4);
        assert_eq!(client.write(b"abcdefghij").await.unwrap(), 10);
        client.rpc.take();

        let calls = server.await.unwrap();
        assert_eq!(
            calls,
            vec![
                (0, b"abcd".to_vec()),
                (0, b"efgh".to_vec()),
                (8, b"ij".to_vec()),
            ]
        );
    }

    #[tokio::test]
    async fn device_read_collects_until_end_reason() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            for (reason, data) in [(1_u32, b"abcd".as_slice()), (4, b"ef".as_slice())] {
                let (xid, procedure, _) = read_rpc_call(&mut stream).await;
                assert_eq!(procedure, DEVICE_READ);
                let mut result = BytesMut::new();
                write_u32(&mut result, 0); // device error
                write_u32(&mut result, reason);
                write_opaque(&mut result, data);
                send_rpc_reply(&mut stream, xid, &result).await;
            }
        });

        let rpc = connect_test_rpc(address).await;
        let mut client = test_client(rpc, 4);
        assert_eq!(client.read(10).await.unwrap(), b"abcdef");
        assert!(!client.io_incomplete);
        client.rpc.take();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn oversized_read_is_drained_before_returning_an_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            for (reason, data) in [(1_u32, b"abcd".as_slice()), (4, b"ef".as_slice())] {
                let (xid, _, _) = read_rpc_call(&mut stream).await;
                let mut result = BytesMut::new();
                write_u32(&mut result, 0);
                write_u32(&mut result, reason);
                write_opaque(&mut result, data);
                send_rpc_reply(&mut stream, xid, &result).await;
            }
        });

        let rpc = connect_test_rpc(address).await;
        let mut client = test_client(rpc, 4);
        assert!(matches!(
            client.read(4).await,
            Err(DeviceError::ResponseTooLarge { limit: 4 })
        ));
        assert!(!client.io_incomplete, "END was consumed despite overflow");
        client.rpc.take();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_read_prevents_session_reuse() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_rpc_call(&mut stream).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        });

        let rpc = connect_test_rpc(address).await;
        let mut client = test_client(rpc, 4);
        assert!(
            tokio::time::timeout(Duration::from_millis(5), client.read(10))
                .await
                .is_err()
        );
        assert!(matches!(
            client.write(b"next").await,
            Err(DeviceError::Protocol(_))
        ));
        client.rpc.take();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_multiblock_write_prevents_session_reuse() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();

            let (first_xid, first_procedure, first_payload) = read_rpc_call(&mut stream).await;
            assert_eq!(first_procedure, DEVICE_WRITE);
            let first_len = u32::from_be_bytes(first_payload[16..20].try_into().unwrap());
            let mut result = BytesMut::new();
            write_u32(&mut result, 0);
            write_u32(&mut result, first_len);
            send_rpc_reply(&mut stream, first_xid, &result).await;

            let _second_call = read_rpc_call(&mut stream).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        });

        let rpc = connect_test_rpc(address).await;
        let mut client = test_client(rpc, 4);
        assert!(
            tokio::time::timeout(Duration::from_millis(5), client.write(b"abcdefghij"))
                .await
                .is_err()
        );
        assert!(matches!(
            client.write(b"next").await,
            Err(DeviceError::Protocol(_))
        ));
        client.rpc.take();
        server.await.unwrap();
    }
}
