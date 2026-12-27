// SPDX-License-Identifier: Apache-2.0

//! Shared graphs of the `GraphDSL` example (Pekko `docs/stream/GraphDSLDocSpec.scala`).

mod reusing_a_flow;
mod simple_graph;
mod unconnected_zip;

pub use reusing_a_flow::reusing_a_flow;
pub use simple_graph::simple_graph;
pub use unconnected_zip::unconnected_zip;
