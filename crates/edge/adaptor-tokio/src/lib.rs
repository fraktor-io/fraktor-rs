// SPDX-License-Identifier: Apache-2.0

//! Tokio TCP gateway for `fraktor-edge`.
//!
//! [`TokioEdgeGateway`] describes an actor that listens for one edge device and stands for it inside
//! an actor system. Tell the actor an `EdgeMessage` to reach the device. Messages from the device
//! arrive at the receiver given to the gateway.
//!
//! The TCP connection is neither encrypted nor authenticated. Use it only on a closed network.

#![deny(missing_docs, clippy::missing_errors_doc, clippy::doc_markdown)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

mod gateway_actor;
mod link;
mod tokio_edge_gateway;

pub use tokio_edge_gateway::TokioEdgeGateway;
