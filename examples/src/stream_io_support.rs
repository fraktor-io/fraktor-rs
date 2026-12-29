// SPDX-License-Identifier: Apache-2.0

//! What the stream IO examples share: a system that runs streams on the calling thread, a sink that
//! collects elements, and the typed view of the untyped byte operators.

mod byte_operator;
mod collector;
mod stream_host;
mod temp_dir;

pub use byte_operator::ByteOperator;
pub use collector::Collector;
pub use stream_host::StreamHost;
pub use temp_dir::TempDir;
