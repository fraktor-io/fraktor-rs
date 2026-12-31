// SPDX-License-Identifier: Apache-2.0

//! Decisions about connections that the operating system refuses to hand over.

mod edge_accept_failure;
mod edge_accept_retry;

pub use edge_accept_failure::EdgeAcceptFailure;
pub use edge_accept_retry::EdgeAcceptRetry;
