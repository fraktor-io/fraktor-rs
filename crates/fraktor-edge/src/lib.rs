// SPDX-License-Identifier: Apache-2.0

//! User-facing `no_std` bundle for `fraktor-edge`.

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

mod edge_bundle;
#[cfg(feature = "client")]
mod edge_client_bundle;
#[cfg(feature = "gateway")]
mod edge_gateway_bundle;

pub use edge_bundle::EdgeBundle;
#[cfg(feature = "client")]
pub use edge_client_bundle::EdgeClientBundle;
#[cfg(feature = "gateway")]
pub use edge_gateway_bundle::EdgeGatewayBundle;
