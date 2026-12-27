// SPDX-License-Identifier: Apache-2.0

//! Tokio TCP, TLS, and WebSocket gateway for `fraktor-edge`.
//!
//! [`TokioEdgeGateway`] describes an actor that listens for one edge device over raw TCP,
//! `rustls` TLS, or WebSocket and stands for it inside an actor system. [`hub::TokioEdgeHub`] accepts multiple
//! concurrent authenticated edge devices across raw TCP, TLS, `ws://`, and `wss://` listeners and
//! hosts one standard proxy actor per device.

#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown
)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

mod gateway_actor;
pub mod hub;
mod link;
mod pending_asks;
mod tokio_edge_gateway;

pub use tokio_edge_gateway::TokioEdgeGateway;
