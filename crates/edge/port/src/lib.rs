// SPDX-License-Identifier: Apache-2.0

//! Sans-IO port traits and wire envelope types for `fraktor-edge`.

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

extern crate alloc;

mod edge_clock_port;
mod edge_codec_port;
mod edge_link_error;
mod edge_link_port;
mod edge_timer_port;
pub mod frame;

pub use edge_clock_port::EdgeClockPort;
pub use edge_codec_port::EdgeCodecPort;
pub use edge_link_error::EdgeLinkError;
pub use edge_link_port::EdgeLinkPort;
pub use edge_timer_port::EdgeTimerPort;
