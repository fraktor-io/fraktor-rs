// SPDX-License-Identifier: Apache-2.0

//! Decisions about frames that arrive as a stream of bytes.

mod edge_frame_limit;
mod edge_payload_progress;

pub use edge_frame_limit::EdgeFrameLimit;
pub use edge_payload_progress::EdgePayloadProgress;
