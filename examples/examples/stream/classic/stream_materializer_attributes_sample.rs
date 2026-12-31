// SPDX-License-Identifier: Apache-2.0

//! Stream `StreamMaterializer`, `Attributes`, materialized values, and fusing / async boundaries.
//!
//! Teaches:
//! - Configuring `StreamMaterializer` with `Attributes` (`input_buffer`, `name`, `dispatcher`,
//!   `with_attributes`)
//! - Observing attribute inheritance and override via `Attributes::and`, `name_lifted`, and
//!   `Source::from_materializer`
//! - Composing materialized values (`TraversalBuilder`, `Keep`,
//!   `add_keep_left`/`right`/`both`/`none`, `transform_mat`)
//! - Distinguishing same-island fusing from cross-island async boundaries (`IslandTracking`,
//!   `ActorGraphInterpreter`)
//! - Running the islands of a `Traversal` under the `StreamSupervisor` of an actor system
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/stream/CompositionDocSpec.scala`
//! - `docs/src/test/scala/docs/stream/StreamBuffersRateSpec.scala`
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_materializer_attributes_sample`

use std::{
  io::{self, Write},
  sync::{mpsc, Arc},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{configuration::LoggingSettings, ActorSystem},
    logging::LogLevel,
    setup::ActorSystemSetup,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_examples::run_example;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute, InputBufferAttribute},
  boundary::{Subscriber, Subscription},
  dsl::{Sink, Source},
  error::StreamError,
  fusing::{ActorGraphInterpreter, GraphInterpreterShell},
  materializer::StreamMaterializer,
  stage::{CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::{IslandTracking, Keep, MatValue, NotUsed, TraversalBuilder},
};

const IO_DISPATCHER: &str = "io-dispatcher";

struct NoopSubscriber;

impl Subscriber<i32> for NoopSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(1)
  }

  fn on_next(&self, _element: i32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, _error: StreamError) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

fn to_io_error(context: &str, err: StreamError) -> io::Error {
  io::Error::other(format!("{context}: {err}"))
}

fn show_attributes_inheritance(supervisor: &StreamSupervisor, out: &mut dyn Write) -> io::Result<()> {
  let base_buf = Attributes::input_buffer(8, 32).map_err(|err| to_io_error("input_buffer", err))?;
  let base_mat =
    StreamMaterializer::from_attributes(base_buf.and(&Attributes::name("app"))).with_supervisor(supervisor);
  let scoped_mat = base_mat.with_attributes(Attributes::dispatcher(IO_DISPATCHER));

  let (observed, summary) = mpsc::sync_channel(1);

  let source = Source::from_materializer(move |_mat, attrs| {
    let name = attrs.name_lifted().unwrap_or_else(|| String::from("<none>"));
    let buf = attrs.get::<InputBufferAttribute>().map(|attr| (attr.initial(), attr.max()));
    let disp = attrs.get::<DispatcherAttribute>().map(|attr| attr.dispatcher().to_string());
    let summary = format!("name={name} buf={buf:?} dispatcher={disp:?} is_async={}", attrs.is_async());
    observed.try_send(summary).map_err(|err| StreamError::from_message(err.to_string()))?;
    Ok(Source::single(1_i32))
  })
  .named("source");

  let sink = Sink::from_subscriber(Arc::new(NoopSubscriber));
  let graph = source
    .to(sink)
    .named("pipeline")
    .add_attributes(Attributes::input_buffer(2, 4).map_err(|err| to_io_error("override buffer", err))?)
    .map_materialized_value(|_created| "materialized-ok");
  let mat_label = graph.run(&scoped_mat).map_err(|err| to_io_error("run", err))?;

  // The island of the stream creates the source on the dispatcher of the attributes.
  let summary = summary.recv_timeout(Duration::from_secs(5)).map_err(io::Error::other)?;
  writeln!(out, "attributes: {summary}")?;
  writeln!(out, "graph-mat: {mat_label}")
}

/// The handler of every port of a stage that neither pulls nor pushes.
struct Idle;

impl InHandler for Idle {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl OutHandler for Idle {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// The factory of a stage that does nothing: a factory gives the logic of its stage and its materialized value.
///
/// Each port needs a handler. Without one the stream does not start.
fn idle_stage<M: Clone + Send + Sync + 'static>(
  value: M,
) -> impl Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<(StageLogic, MatValue), StreamError> + Send + Sync {
  move |inlets, outlets, _cx| {
    let (inlet_count, outlet_count) = (inlets.len(), outlets.len());
    let mut logic = StageLogic::new(inlets, outlets);
    (0..inlet_count).for_each(|index| logic.set_in_handler(index, Box::new(Idle)));
    (0..outlet_count).for_each(|index| logic.set_out_handler(index, Box::new(Idle)));
    Ok((logic, MatValue::new(value.clone())))
  }
}

fn show_mat_value_composition(mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let direct = Keep::both("left-direct", 99_u32);
  writeln!(out, "keep-direct: {direct:?}")?;

  let mut both_builder = TraversalBuilder::linear();
  both_builder.push_atomic(1, 0, 1, idle_stage(String::from("src-mat")));
  both_builder.push_atomic(2, 1, 0, idle_stage(42_u32));
  both_builder.add_keep_both();
  both_builder.complete().map_err(|err| to_io_error("both complete", err))?;
  let both_traversal = both_builder.build_traversal().map_err(|err| to_io_error("both build", err))?;
  let both_val = mat.materialize_traversal(&both_traversal).map_err(|err| to_io_error("both mat", err))?;
  let (left_val, right_val) =
    both_val.downcast::<(MatValue, MatValue)>().map_err(|_| io::Error::other("expected (MatValue, MatValue)"))?;
  let left_text = left_val.downcast::<String>().map_err(|_| io::Error::other("expected String"))?;
  let right_num = right_val.downcast::<u32>().map_err(|_| io::Error::other("expected u32"))?;
  writeln!(out, "traversal-keep-both: ({left_text}, {right_num})")?;

  let mut left_builder = TraversalBuilder::linear();
  left_builder.push_atomic(1, 0, 1, idle_stage(10_u32));
  left_builder.transform_mat(|val| {
    let n = val.downcast::<u32>().map_err(|_| StreamError::from_message("expected u32"))?;
    Ok(MatValue::new(n * 3))
  });
  left_builder.push_atomic(2, 1, 0, idle_stage(20_u32));
  left_builder.add_keep_left();
  left_builder.complete().map_err(|err| to_io_error("left complete", err))?;
  let left_traversal = left_builder.build_traversal().map_err(|err| to_io_error("left build", err))?;
  let left_res = mat
    .materialize_traversal(&left_traversal)
    .map_err(|err| to_io_error("left mat", err))?
    .downcast::<u32>()
    .map_err(|_| io::Error::other("expected u32"))?;

  let mut none_builder = TraversalBuilder::linear();
  none_builder.push_atomic(1, 0, 1, idle_stage(1_u32));
  none_builder.push_atomic(2, 1, 0, idle_stage(2_u32));
  none_builder.add_keep_none();
  none_builder.complete().map_err(|err| to_io_error("none complete", err))?;
  let none_traversal = none_builder.build_traversal().map_err(|err| to_io_error("none build", err))?;
  let none_res = mat
    .materialize_traversal(&none_traversal)
    .map_err(|err| to_io_error("none mat", err))?
    .downcast::<NotUsed>()
    .map_err(|_| io::Error::other("expected NotUsed"))?;

  writeln!(out, "traversal-keep-left-transformed: {left_res} keep-none: {none_res:?}")
}

fn show_fusing_and_async_boundary(out: &mut dyn Write) -> io::Result<()> {
  let mut tracking = IslandTracking::new();
  let slot_a = tracking.wire_in().map_err(|err| to_io_error("wire_in a", err))?;
  let fused_same = tracking.wire_out_is_fused(slot_a).map_err(|err| to_io_error("wire_out same", err))?;

  tracking.enter_island(1);
  let slot_b = tracking.wire_in().map_err(|err| to_io_error("wire_in b", err))?;
  let cross_to_root = tracking.wire_out_is_fused(slot_a).map_err(|err| to_io_error("wire_out cross", err))?;
  let _exited = tracking.exit_island().map_err(|err| to_io_error("exit_island", err))?;

  writeln!(
    out,
    "fusing: slot_a={slot_a} same_island_fused={fused_same} slot_b_local={slot_b} cross_island_fused={cross_to_root}"
  )?;

  let shell = GraphInterpreterShell::new(1, "fused-island");
  let mut actor = ActorGraphInterpreter::new("stream-dispatcher", 2, shell);
  actor.register_shell(GraphInterpreterShell::new(2, "sub-fused-island"));
  let registered = (actor.active_shell_count(), actor.new_shell_count(), actor.short_circuit_len());

  let started = actor.finish_shell_registration();
  let hosted = (actor.active_shell_count(), actor.new_shell_count());
  let completed = actor.complete_shell(1) && actor.complete_shell(2);

  writeln!(
    out,
    "island-actor: registered={registered:?} started={started} hosted={hosted:?} completed={completed} stopped={}",
    actor.is_stopped()
  )
}

fn no_executor() -> io::Error {
  io::Error::other("the boundary has no executor")
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let boundary = Arc::new(ChannelBoundary::new());
  let default = boundary.default_dispatcher_executor_factory().ok_or_else(no_executor)?;
  let internal = boundary.internal_dispatcher_executor_factory().ok_or_else(no_executor)?;
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, default.clone(), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5))
    .with_executor(IO_DISPATCHER, default, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers);
  let system = ActorSystem::with_setup("StreamMaterializerAttributes", boundary, setup);
  let supervisor = StreamSupervisor::start(&system).map_err(io::Error::other)?;
  let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);
  show_attributes_inheritance(&supervisor, out)?;
  show_mat_value_composition(&mat, out)?;
  show_fusing_and_async_boundary(out)?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
