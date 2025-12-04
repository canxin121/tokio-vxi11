use crate::portmapper::{Mapping, PortMapperClient};
use crate::rpc::{RpcClient, RpcError};
use crate::xdr::{write_bool, write_i32, write_opaque, write_string, write_u32, XdrCursor};
use bytes::BytesMut;
use std::{io, time::Duration};
use tokio::{net::lookup_host, task, time::timeout};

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
}

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

impl DeviceClient {
    pub async fn connect(host: &str, device: &str) -> DeviceResult<Self> {
        Self::connect_with_timeout(host, device, DEFAULT_TIMEOUT).await
    }

    pub async fn connect_with_timeout(
        host: &str,
        device: &str,
        overall_timeout: Duration,
    ) -> DeviceResult<Self> {
        let mut pm = PortMapperClient::connect_with_timeout(host, overall_timeout).await?;
        let port = pm.get_port(Mapping::tcp(DEVICE_CORE, DEVICE_CORE_VERSION)).await?;

        let mut addrs = timeout(overall_timeout, lookup_host((host, port)))
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "device DNS lookup timed out",
                )
            })??;
        let addr = addrs.next().ok_or_else(|| io::Error::new(io::ErrorKind::Other, "no address"))?;
        let mut rpc = RpcClient::connect(
            addr,
            DEVICE_CORE,
            DEVICE_CORE_VERSION,
            overall_timeout,
            overall_timeout,
        )
        .await?;

        let mut payload = BytesMut::with_capacity(64);
        write_i32(&mut payload, 0x1234); // client id
        write_bool(&mut payload, false); // lock device
        write_u32(&mut payload, 10_000); // lock timeout
        write_string(&mut payload, device);

        let reply = rpc.call(CREATE_LINK, &payload).await?;
        let mut cursor = XdrCursor::new(&reply);
        DeviceErrorCode::from(cursor.read_u32()?).ensure_ok()?;
        let link_id = cursor.read_u32()?;
        cursor.read_u32()?; // abort port
        cursor.read_u32()?; // max recv size

        Ok(Self {
            rpc: Some(rpc),
            link_id,
        })
    }

    fn rpc(&mut self) -> DeviceResult<&mut RpcClient> {
        self.rpc
            .as_mut()
            .ok_or(DeviceError::Protocol("client already closed"))
    }

    pub async fn close(&mut self) -> DeviceResult<()> {
        if let Some(mut rpc) = self.rpc.take() {
            let mut payload = BytesMut::with_capacity(12);
            write_u32(&mut payload, self.link_id);
            write_u32(&mut payload, 0);
            write_u32(&mut payload, 0);
            let reply = rpc.call(DESTROY_LINK, &payload).await?;
            let mut cursor = XdrCursor::new(&reply);
            DeviceErrorCode::from(cursor.read_u32()?).ensure_ok()?;
        }
        Ok(())
    }

    pub async fn write(&mut self, data: &[u8]) -> DeviceResult<u32> {
        let mut payload = BytesMut::with_capacity(32 + data.len());
        write_u32(&mut payload, self.link_id);
        write_u32(&mut payload, 10_000); // io timeout
        write_u32(&mut payload, 10_000); // lock timeout
        // Set OP_FLAG_END on this write so that the
        // instrument sees a complete message, matching
        // the behavior of common VXI-11 clients.
        write_u32(&mut payload, 8); // flags (OP_FLAG_END)
        write_opaque(&mut payload, data);

        let reply = self.rpc()?.call(DEVICE_WRITE, &payload).await?;
        let mut cursor = XdrCursor::new(&reply);
        DeviceErrorCode::from(cursor.read_u32()?).ensure_ok()?;
        Ok(cursor.read_u32()?)
    }

    pub async fn read(&mut self, max_len: u32) -> DeviceResult<Vec<u8>> {
        let mut payload = BytesMut::with_capacity(32);
        write_u32(&mut payload, self.link_id);
        write_u32(&mut payload, max_len);
        write_u32(&mut payload, 10_000);
        write_u32(&mut payload, 10_000);
        write_u32(&mut payload, 0);
        payload.extend_from_slice(&[0, 0, 0, 0]); // term char

        let reply = self.rpc()?.call(DEVICE_READ, &payload).await?;
        let mut cursor = XdrCursor::new(&reply);
        DeviceErrorCode::from(cursor.read_u32()?).ensure_ok()?;
        cursor.read_u32()?; // reason
        let data = cursor.read_bytes()?;
        Ok(data)
    }

    pub async fn read_stb(&mut self) -> DeviceResult<u8> {
        let mut payload = BytesMut::with_capacity(16);
        write_u32(&mut payload, self.link_id);
        write_u32(&mut payload, 0);
        write_u32(&mut payload, 10_000);
        write_u32(&mut payload, 10_000);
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
        let mut payload = BytesMut::with_capacity(16);
        write_u32(&mut payload, self.link_id);
        write_u32(&mut payload, 0); // flags
        write_u32(&mut payload, 10_000); // lock timeout
        write_u32(&mut payload, 10_000); // io timeout
        let reply = self.rpc()?.call(procedure, &payload).await?;
        let mut cursor = XdrCursor::new(&reply);
        DeviceErrorCode::from(cursor.read_u32()?).ensure_ok()?;
        Ok(())
    }
}

impl Drop for DeviceClient {
    fn drop(&mut self) {
        if let Some(mut rpc) = self.rpc.take() {
            let link = self.link_id;
            task::spawn(async move {
                let mut payload = BytesMut::with_capacity(12);
                write_u32(&mut payload, link);
                write_u32(&mut payload, 0);
                write_u32(&mut payload, 0);
                let _ = rpc.call(DESTROY_LINK, &payload).await;
            });
        }
    }
}
