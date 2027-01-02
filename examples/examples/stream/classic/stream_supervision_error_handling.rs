// SPDX-License-Identifier: Apache-2.0

//! Stream failures: stop, `recover`, `recoverWithRetries`, and the supervision strategies resume and restart.
//!
//! Teaches:
//! - Observing the failure of an operator in the materialized value of the sink (the default is to stop)
//! - Setting a `SupervisionDecider` for a whole graph (`RunnableGraph::with_attributes`) or for one
//!   section (`Flow::with_attributes`)
//! - Dropping the failed element and keeping the state (`Resume`), or also resetting the state (`Restart`)
//! - Ending with a replacement element (`RecoverStage`) or going on with a second source
//!   (`RecoverWithStage::with_retries`)
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/stream/FlowErrorDocSpec.scala:27-38` (`#stop`)
//! - `docs/src/test/scala/docs/stream/FlowErrorDocSpec.scala:40-58` (`#resume`)
//! - `docs/src/test/scala/docs/stream/FlowErrorDocSpec.scala:60-78` (`#resume-section`)
//! - `docs/src/test/scala/docs/stream/FlowErrorDocSpec.scala:80-100` (`#restart-section`)
//! - `docs/src/test/scala/docs/stream/FlowErrorDocSpec.scala:102-125` (`#recover`)
//! - `docs/src/test/scala/docs/stream/FlowErrorDocSpec.scala:127-156` (`#recoverWithRetries`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_supervision_error_handling`

use std::{
  fmt::Debug,
  io::{self, Write},
  sync::Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_examples::{
  run_example,
  stream_supervision_error_handling::{
    recover_from_bad_value, recover_with_plan_b, restart_on_negative_number, resume_on_division_by_zero,
    running_total_with_negative_number, sum_of_quotients, sum_of_supervised_section, supervised_sum_of_quotients,
  },
  stream_support::StreamRunner,
};
use fraktor_stream_kernel::kernel::{dsl::RunnableGraph, operators::basic_sources_sinks::SinkValue};

fn show<T: Clone + Debug + Send + 'static>(
  scenario: &str,
  graph: &RunnableGraph<SinkValue<T>>,
  runner: &mut StreamRunner,
  out: &mut dyn Write,
) -> io::Result<()> {
  match runner.run_value(graph) {
    | Ok(value) => writeln!(out, "{scenario}: completed with {value:?}"),
    | Err(error) => writeln!(out, "{scenario}: failed with \"{error}\""),
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let mut runner = StreamRunner::start("StreamSupervision", Arc::new(ChannelBoundary::new()))?;
  let resume = resume_on_division_by_zero;
  show("stop", &sum_of_quotients(), &mut runner, out)?;
  show("resume", &supervised_sum_of_quotients(resume()), &mut runner, out)?;
  show("resume section", &sum_of_supervised_section(resume()), &mut runner, out)?;
  let totals = running_total_with_negative_number(restart_on_negative_number());
  show("restart section", &totals, &mut runner, out)?;
  show("recover", &recover_from_bad_value(|error| Some(error.to_string())), &mut runner, out)?;
  show("recoverWithRetries", &recover_with_plan_b(1), &mut runner, out)
}

fn main() -> io::Result<()> {
  run_example(run)
}
