use std::{io, time::Duration};

use bytes::BytesMut;
use tokio::net::lookup_host;
use tokio::time::timeout;

use crate::rpc::{RpcClient, RpcError};
use crate::xdr::{XdrCursor, write_u32};

const PORTMAPPER_PROG: u32 = 100_000;
const PORTMAPPER_VERS: u32 = 2;
const PMAPPROC_GETPORT: u32 = 3;
pub const PORTMAPPER_PORT: u16 = 111;

pub const PORTMAPPER_PROT_TCP: u32 = 6;

#[derive(Debug, Clone, Copy)]
pub struct Mapping {
    pub program: u32,
    pub version: u32,
    pub protocol: u32,
    pub port: u32,
}

impl Mapping {
    pub fn tcp(program: u32, version: u32) -> Self {
        Self {
            program,
            version,
            protocol: PORTMAPPER_PROT_TCP,
            port: 0,
        }
    }
}

pub struct PortMapperClient {
    rpc: RpcClient,
}
impl PortMapperClient {
    pub async fn connect_with_timeout(
        host: &str,
        overall_timeout: Duration,
    ) -> Result<Self, io::Error> {
        let mut addrs = timeout(overall_timeout, lookup_host((host, PORTMAPPER_PORT)))
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "portmapper DNS lookup timed out")
            })??;
        let addr = addrs.next().ok_or_else(|| io::Error::other("no address"))?;
        let rpc = RpcClient::connect(
            addr,
            PORTMAPPER_PROG,
            PORTMAPPER_VERS,
            overall_timeout,
            overall_timeout,
        )
        .await?;
        Ok(Self { rpc })
    }

    pub async fn get_port(&mut self, mapping: Mapping) -> Result<u16, RpcError> {
        let mut buf = BytesMut::with_capacity(16);
        write_u32(&mut buf, mapping.program);
        write_u32(&mut buf, mapping.version);
        write_u32(&mut buf, mapping.protocol);
        write_u32(&mut buf, mapping.port);
        let payload = self.rpc.call(PMAPPROC_GETPORT, &buf).await?;
        let mut cursor = XdrCursor::new(&payload);
        let port = cursor.read_u32()?;
        if port == 0 {
            return Err(RpcError::ProgramUnavailable);
        }
        u16::try_from(port).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("portmapper returned invalid TCP port {port}"),
            )
            .into()
        })
    }
}
