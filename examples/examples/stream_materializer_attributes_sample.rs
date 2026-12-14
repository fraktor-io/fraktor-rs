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
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/stream/CompositionDocSpec.scala`
//! - `docs/src/test/scala/docs/stream/StreamBuffersRateSpec.scala`
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_materializer_attributes_sample`

extern crate fraktor_actor;

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
};

use fraktor_examples::run_example;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute, InputBufferAttribute},
  boundary::{Subscriber, Subscription},
  dsl::{Sink, Source},
  error::StreamError,
  fusing::{ActorGraphInterpreter, GraphInterpreterShell},
  materializer::StreamMaterializer,
  traversal::{IslandTracking, Keep, MatValue, NotUsed, TraversalBuilder},
};

struct NoopSubscriber;

impl Subscriber<i32> for NoopSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
    subscription.request(1);
  }

  fn on_next(&self, _element: i32) {}

  fn on_error(&self, _error: StreamError) {}

  fn on_complete(&self) {}
}

fn to_io_error(context: &str, err: StreamError) -> io::Error {
  io::Error::other(format!("{context}: {err}"))
}

fn show_attributes_inheritance(out: &mut dyn Write) -> io::Result<()> {
  let base_buf = Attributes::input_buffer(8, 32).map_err(|err| to_io_error("input_buffer", err))?;
  let base_mat = StreamMaterializer::from_attributes(base_buf.and(&Attributes::name("app")));
  let scoped_mat = base_mat.with_attributes(Attributes::dispatcher("io-dispatcher"));

  let observed = Arc::new(Mutex::new(String::new()));
  let observed_clone = Arc::clone(&observed);

  let source = Source::from_materializer(move |_mat, attrs| {
    let name = attrs.name_lifted().unwrap_or_else(|| String::from("<none>"));
    let buf = attrs.get::<InputBufferAttribute>().map(|attr| (attr.initial(), attr.max()));
    let disp = attrs.get::<DispatcherAttribute>().map(|attr| attr.dispatcher().to_string());
    let summary = format!("name={name} buf={buf:?} dispatcher={disp:?} is_async={}", attrs.is_async());
    if let Ok(mut guard) = observed_clone.lock() {
      *guard = summary;
    }
    Ok(Source::single(1_i32))
  })
  .named("source");

  let sink = Sink::from_subscriber(Arc::new(NoopSubscriber));
  let graph = source
    .to_mat(sink)
    .named("pipeline")
    .add_attributes(Attributes::input_buffer(2, 4).map_err(|err| to_io_error("override buffer", err))?)
    .map_materialized_value(|()| "materialized-ok");
  let mat_label = graph.run(&scoped_mat);

  let summary = observed.lock().map(|guard| guard.clone()).unwrap_or_default();
  writeln!(out, "attributes: {summary}")?;
  writeln!(out, "graph-mat: {mat_label}")
}

fn show_mat_value_composition(mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let direct = Keep::both("left-direct", 99_u32);
  writeln!(out, "keep-direct: {direct:?}")?;

  let mut both_builder = TraversalBuilder::linear();
  both_builder.push_atomic(1, 0, 1, |_attrs| Ok(MatValue::new(String::from("src-mat"))));
  both_builder.push_atomic(2, 1, 0, |_attrs| Ok(MatValue::new(42_u32)));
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
  left_builder.push_atomic(1, 0, 1, |_attrs| Ok(MatValue::new(10_u32)));
  left_builder.transform_mat(|val| {
    let n = val.downcast::<u32>().map_err(|_| StreamError::from_message("expected u32"))?;
    Ok(MatValue::new(n * 3))
  });
  left_builder.push_atomic(2, 1, 0, |_attrs| Ok(MatValue::new(20_u32)));
  left_builder.add_keep_left();
  left_builder.complete().map_err(|err| to_io_error("left complete", err))?;
  let left_traversal = left_builder.build_traversal().map_err(|err| to_io_error("left build", err))?;
  let left_res = mat
    .materialize_traversal(&left_traversal)
    .map_err(|err| to_io_error("left mat", err))?
    .downcast::<u32>()
    .map_err(|_| io::Error::other("expected u32"))?;

  let mut none_builder = TraversalBuilder::linear();
  none_builder.push_atomic(1, 0, 1, |_attrs| Ok(MatValue::new(1_u32)));
  none_builder.push_atomic(2, 1, 0, |_attrs| Ok(MatValue::new(2_u32)));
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
  actor.enqueue_short_circuit(10);
  actor.enqueue_short_circuit(20);
  actor.enqueue_short_circuit(30);
  let before_resume = (actor.current_limit(), actor.short_circuit_len(), actor.is_resume_pending());

  actor.handle_resume();
  let after_resume = (actor.current_limit(), actor.short_circuit_len(), actor.is_resume_pending());
  let completed = actor.complete_shell(1);

  writeln!(
    out,
    "island-actor: before_resume={before_resume:?} after_resume={after_resume:?} completed={completed} stopped={}",
    actor.is_stopped()
  )
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let mat = StreamMaterializer::defaults();
  show_attributes_inheritance(out)?;
  show_mat_value_composition(&mat, out)?;
  show_fusing_and_async_boundary(out)?;
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
