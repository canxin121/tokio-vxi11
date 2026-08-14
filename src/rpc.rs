use bytes::BytesMut;
use std::{io, net::SocketAddr, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::xdr::{XdrCursor, write_u32};

const MAX_RPC_RECORD_SIZE: usize = 64 * 1024 * 1024;

#[derive(thiserror::Error, Debug)]
pub enum RpcError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("RPC message rejected (status {0})")]
    Rejected(u32),
    #[error("RPC program mismatch")]
    ProgramMismatch,
    #[error("RPC program is not registered with the portmapper")]
    ProgramUnavailable,
    #[error("RPC call failed (accept status {0})")]
    CallFailed(u32),
    #[error("RPC reply XID mismatch")]
    XidMismatch,
    #[error("RPC call timed out")]
    Timeout,
    #[error("RPC timeout must be greater than zero")]
    InvalidTimeout,
    #[error("RPC connection is unusable after an earlier transport/protocol failure")]
    ConnectionPoisoned,
    #[error("RPC record exceeded the {0}-byte safety limit")]
    RecordTooLarge(usize),
}

pub struct RpcClient {
    stream: TcpStream,
    program: u32,
    version: u32,
    next_xid: u32,
    rpc_timeout: Duration,
    poisoned: bool,
}

impl RpcClient {
    pub async fn connect(
        addr: SocketAddr,
        program: u32,
        version: u32,
        rpc_timeout: Duration,
        connect_timeout: Duration,
    ) -> Result<Self, io::Error> {
        let stream = match timeout(connect_timeout, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "RPC connect timed out",
                ));
            }
        };
        Ok(Self {
            stream,
            program,
            version,
            next_xid: 1,
            rpc_timeout,
            poisoned: false,
        })
    }

    /// Change the idle timeout used by subsequent RPC stream operations.
    ///
    /// This is deliberately separate from the TCP connection timeout: a
    /// driver may use a short deadline while establishing a session, then a
    /// longer deadline for commands that legitimately take the instrument
    /// more time to process.
    pub(crate) fn set_rpc_timeout(&mut self, rpc_timeout: Duration) -> Result<(), RpcError> {
        if rpc_timeout.is_zero() {
            return Err(RpcError::InvalidTimeout);
        }
        self.rpc_timeout = rpc_timeout;
        Ok(())
    }

    fn next_xid(&mut self) -> u32 {
        let xid = self.next_xid;
        self.next_xid = self.next_xid.wrapping_add(1);
        xid
    }

    pub async fn call(&mut self, procedure: u32, payload: &[u8]) -> Result<Vec<u8>, RpcError> {
        if self.poisoned {
            return Err(RpcError::ConnectionPoisoned);
        }

        // Pessimistically mark the stream before the first await. If an outer
        // timeout/cancellation drops this future mid-RPC, the flag remains set
        // and a late reply cannot be consumed by a later call.
        self.poisoned = true;
        let result = self.call_inner(procedure, payload).await;
        if matches!(
            result,
            Ok(_)
                | Err(RpcError::Rejected(_)
                    | RpcError::ProgramMismatch
                    | RpcError::ProgramUnavailable
                    | RpcError::CallFailed(_))
        ) {
            // These outcomes consumed a complete RPC reply, so the record
            // stream remains aligned and can safely be reused.
            self.poisoned = false;
        }
        result
    }

    async fn call_inner(&mut self, procedure: u32, payload: &[u8]) -> Result<Vec<u8>, RpcError> {
        let xid = self.next_xid();

        let mut body = BytesMut::with_capacity(64 + payload.len());
        write_u32(&mut body, xid);
        write_u32(&mut body, 0); // CALL
        write_u32(&mut body, 2); // RPC version
        write_u32(&mut body, self.program);
        write_u32(&mut body, self.version);
        write_u32(&mut body, procedure);
        write_u32(&mut body, 0); // auth flavor (AUTH_NULL)
        write_u32(&mut body, 0); // auth length
        write_u32(&mut body, 0); // verifier flavor
        write_u32(&mut body, 0); // verifier length
        body.extend_from_slice(payload);

        let len = u32::try_from(body.len()).map_err(|_| RpcError::RecordTooLarge(body.len()))?;
        let mut header = BytesMut::with_capacity(4);
        // Single-fragment record with the "last fragment" bit set.
        write_u32(&mut header, 0x8000_0000 | len);

        // Apply the RPC timeout per I/O operation so that long
        // transfers with steady progress are allowed, while idle
        // periods still time out.
        timeout(self.rpc_timeout, self.stream.write_all(&header))
            .await
            .map_err(|_| RpcError::Timeout)??;
        timeout(self.rpc_timeout, self.stream.write_all(&body))
            .await
            .map_err(|_| RpcError::Timeout)??;

        // Replies may be split into multiple record-marked fragments.
        // Collect all fragments until the "last fragment" bit is set.
        let mut reply = Vec::new();
        loop {
            let mut hdr = [0u8; 4];
            timeout(self.rpc_timeout, self.stream.read_exact(&mut hdr))
                .await
                .map_err(|_| RpcError::Timeout)??;
            let frag_len = u32::from_be_bytes(hdr);
            let last_fragment = (frag_len & 0x8000_0000) != 0;
            let payload_len = (frag_len & 0x7FFF_FFFF) as usize;

            let new_len = reply
                .len()
                .checked_add(payload_len)
                .ok_or(RpcError::RecordTooLarge(usize::MAX))?;
            if new_len > MAX_RPC_RECORD_SIZE {
                return Err(RpcError::RecordTooLarge(new_len));
            }

            let mut frag = vec![0u8; payload_len];
            timeout(self.rpc_timeout, self.stream.read_exact(&mut frag))
                .await
                .map_err(|_| RpcError::Timeout)??;
            reply.extend_from_slice(&frag);

            if last_fragment {
                break;
            }
        }

        let mut cursor = XdrCursor::new(&reply);
        let reply_xid = cursor.read_u32()?;
        if reply_xid != xid {
            return Err(RpcError::XidMismatch);
        }

        let msg_type = cursor.read_u32()?; // 1 = REPLY
        if msg_type != 1 {
            return Err(RpcError::Rejected(msg_type));
        }

        let reply_stat = cursor.read_u32()?;
        if reply_stat != 0 {
            return Err(RpcError::Rejected(reply_stat));
        }

        // Verifier (flavor + length + bytes)
        cursor.read_u32()?; // flavor
        let verf_len = cursor.read_u32()? as usize;
        if verf_len > 0 {
            cursor.read_fixed_opaque(verf_len)?;
        }

        let accept_stat = cursor.read_u32()?;
        if accept_stat == 2 {
            return Err(RpcError::ProgramMismatch);
        }
        if accept_stat != 0 {
            return Err(RpcError::CallFailed(accept_stat));
        }

        Ok(cursor.remaining().to_vec())
    }
}
