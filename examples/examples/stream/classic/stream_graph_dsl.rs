// SPDX-License-Identifier: Apache-2.0

//! `GraphDSL`: fan-out with `Broadcast`, fan-in with `Merge`, and a graph that cannot be built.
//!
//! Teaches:
//! - Wiring stages with `GraphDsl::from`, `PortOps::via`, `PortOps::to_fan_in`, and `PortOps::to`
//! - Using one flow several times in a graph and keeping the materialized values of two sinks
//! - Getting an error instead of a graph when a port is left open
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/stream/GraphDSLDocSpec.scala:32-47` (`#simple-graph-dsl`)
//! - `docs/src/test/scala/docs/stream/GraphDSLDocSpec.scala:57-70` (`#simple-graph`)
//! - `docs/src/test/scala/docs/stream/GraphDSLDocSpec.scala:75-96` (`#graph-dsl-reusing-a-flow`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_graph_dsl`

use std::{
  io::{self, Write},
  sync::Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::LoggingSettings, ActorSystem},
  logging::LogLevel,
  setup::ActorSystemSetup,
};
use fraktor_examples::{
  run_example,
  stream_collecting_subscriber::CollectingSubscriber,
  stream_graph_dsl::{reusing_a_flow, simple_graph, unconnected_zip},
};
use fraktor_stream_kernel::kernel::{
  error::StreamError, materializer::StreamMaterializer, stage_actor::StreamSupervisor,
};

fn stream_error(error: StreamError) -> io::Error {
  io::Error::other(error.to_string())
}

fn run_simple_graph(system: &mut ActorSystem, mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let subscriber = CollectingSubscriber::new();
  simple_graph(&subscriber.sink()).and_then(|graph| graph.run(mat)).map_err(stream_error)?;
  system.run_until_idle();
  subscriber.request(20).map_err(stream_error)?;
  system.run_until_idle();

  let mut items = subscriber.items();
  // The two branches of a merge have no order between them.
  items.sort_unstable();
  writeln!(out, "broadcast and merge: {items:?}")?;
  writeln!(out, "completed: {}", matches!(subscriber.end(), Some(Ok(()))))
}

fn run_reused_flow(system: &mut ActorSystem, mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let (top, bottom) = (CollectingSubscriber::new(), CollectingSubscriber::new());
  let top_sink = top.sink().map_materialized_value(|_| "top");
  let bottom_sink = bottom.sink().map_materialized_value(|_| "bottom");
  let graph = reusing_a_flow(&top_sink, &bottom_sink).map_err(stream_error)?;
  let materialized = graph.run(mat).map_err(stream_error)?;
  system.run_until_idle();
  for subscriber in [&top, &bottom] {
    subscriber.request(1).map_err(stream_error)?;
  }
  system.run_until_idle();

  writeln!(out, "materialized: {materialized:?}")?;
  writeln!(out, "top: {top}")?;
  writeln!(out, "bottom: {bottom}")
}

fn show_open_port(out: &mut dyn Write) -> io::Result<()> {
  match unconnected_zip() {
    | Ok(_) => Err(io::Error::other("a graph with an open port was built")),
    | Err(error) => writeln!(out, "zip without a downstream: {error}"),
  }
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("StreamGraphDsl", Arc::new(ChannelBoundary::new()), setup);
  let supervisor = StreamSupervisor::start(&system).map_err(io::Error::other)?;
  let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);
  run_simple_graph(&mut system, &mat, out)?;
  run_reused_flow(&mut system, &mat, out)?;
  show_open_port(out)?;
  mat.shutdown();
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
