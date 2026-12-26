// SPDX-License-Identifier: Apache-2.0

//! TCP, TLS, or WebSocket connection of an edge device, split between its task and the gateway actor.

mod accept_mode;
mod link_event;
mod link_server;
mod link_waker;
mod outbound_queue;
#[cfg(test)]
mod probe_test;
mod tokio_edge_link;
mod transport_stream;
mod websocket_bytes;

pub(crate) use accept_mode::AcceptMode;
pub(crate) use link_event::LinkEvent;
pub(crate) use link_server::{LinkServer, SystemEnd};
pub(crate) use link_waker::LinkWaker;
pub(crate) use outbound_queue::{OutboundQueue, QueuedFrame};
pub(crate) use tokio_edge_link::TokioEdgeLink;
