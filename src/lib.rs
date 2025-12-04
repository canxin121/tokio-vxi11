//! Tokio-based utilities for speaking the VXI-11 RPC protocol.
//!
//! The crate currently provides a minimal async client that can
//! connect to an instrument via the LXI/VXI-11 core service,
//! and issue basic create-link/read/write/destroy-link requests.

mod client;
mod portmapper;
mod rpc;
mod xdr;

pub use client::{DeviceClient, DeviceError, DeviceErrorCode};
