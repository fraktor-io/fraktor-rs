// SPDX-License-Identifier: Apache-2.0

//! A stream with a kill switch of its own (`#unique-shutdown`, `#unique-abort`).

use fraktor_stream_kernel::kernel::{
  dsl::{Flow, RunnableGraph, Sink, Source},
  flow_control::{KillSwitches, UniqueKillSwitch},
  graph_ops::GraphFlow,
  traversal::Keep,
};

/// Runs `source` to `sink` through a flow that materializes a new [`UniqueKillSwitch`] for each run.
#[must_use]
pub fn unique_kill_switch_graph<T: Send + 'static, M: Send + 'static>(
  source: Source<T>,
  sink: Sink<T, M>,
) -> RunnableGraph<(UniqueKillSwitch, M)> {
  let single = Flow::from_graph(GraphFlow::from_flow_stage(KillSwitches::single::<T>()));
  source.via_mat(single, Keep::right).to_mat(sink, Keep::both)
}
