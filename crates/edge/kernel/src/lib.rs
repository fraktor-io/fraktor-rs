// SPDX-License-Identifier: Apache-2.0

//! Sans-IO client bridge and gateway proxy kernel for `fraktor-edge`.

#![no_std]
#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown,
  clippy::empty_docs,
  clippy::doc_lazy_continuation,
  clippy::suspicious_doc_comments,
  clippy::needless_doctest_main
)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

mod edge_client_bridge;
mod edge_gateway_proxy;
mod edge_gateway_session;
mod flow;
mod link_slot;
pub mod message;
pub mod wire;

pub use edge_client_bridge::EdgeClientBridge;
pub use edge_gateway_proxy::EdgeGatewayProxy;
pub use edge_gateway_session::EdgeGatewaySession;
