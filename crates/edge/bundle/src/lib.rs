// SPDX-License-Identifier: Apache-2.0

//! User-facing `no_std` bundle for `fraktor-edge`, with optional Tokio gateway wiring under
//! features `gateway,tokio`.

#![cfg_attr(not(feature = "tokio"), no_std)]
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

mod edge_config;

pub use edge_config::EdgeConfig;
