// SPDX-License-Identifier: Apache-2.0

//! A stream that ends together with others (`#shared-shutdown`, `#shared-abort`).

use fraktor_stream_kernel::kernel::{
  dsl::{RunnableGraph, Sink, Source},
  flow_control::SharedKillSwitch,
  traversal::NotUsed,
};

/// Counts to `sink` through a flow of `kill_switch`, which ends every stream that uses it.
#[must_use]
pub fn shared_kill_switch_graph(
  counting: Source<i32>,
  kill_switch: &SharedKillSwitch,
  sink: Sink<i32, NotUsed>,
) -> RunnableGraph<NotUsed> {
  counting.via_stage(kill_switch.flow()).to(sink)
}
