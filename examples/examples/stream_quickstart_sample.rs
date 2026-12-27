// SPDX-License-Identifier: Apache-2.0

//! Stream quickstart: `Source`, `Flow`, `Sink`, `RunnableGraph`, and demand-driven delivery.
//!
//! Teaches:
//! - Building a `Source` (`Source::single`, `Source::from_vec`, `Source::from_vec_then_fail`)
//! - Materializing a `Flow` transform (`Flow::from_function`, `Source::via`)
//! - Connecting a `Source` to a `Sink` (`Sink::from_subscriber`, `Sink::as_publisher`) via `to_mat`
//!   and `run_with`
//! - Pulling elements with explicit Reactive Streams demand (`Subscription::request`)
//! - Observing normal completion, error propagation, and `StreamMaterializer::shutdown`
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/stream/QuickStartDocSpec.scala`
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_quickstart_sample`

use std::{
  fmt,
  io::{self, Write},
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::{configuration::LoggingSettings, ActorSystem},
  logging::LogLevel,
  setup::ActorSystemSetup,
};
use fraktor_examples::run_example;
use fraktor_stream_kernel::kernel::{
  boundary::{Publisher, Subscriber, Subscription},
  dsl::{Flow, Sink, Source},
  error::StreamError,
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
};

#[derive(Default)]
struct Received {
  subscription: Option<Arc<dyn Subscription>>,
  items: Vec<i32>,
  completed: bool,
  error: Option<String>,
}

/// Keeps what the stream signals.
#[derive(Default)]
struct CollectingSubscriber {
  received: Mutex<Received>,
}

impl CollectingSubscriber {
  fn update(&self, change: impl FnOnce(&mut Received)) {
    if let Ok(mut received) = self.received.lock() {
      change(&mut received);
    }
  }

  /// Requests `n` elements and runs the actors of the stream on this thread until they have no more work.
  fn request(&self, n: i64, system: &mut ActorSystem) -> io::Result<()> {
    system.run_until_idle();
    let subscription = self.received.lock().ok().and_then(|received| received.subscription.clone());
    if let Some(subscription) = subscription {
      subscription.request(n).map_err(stream_error)?;
    }
    system.run_until_idle();
    Ok(())
  }
}

impl fmt::Display for CollectingSubscriber {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let received = self.received.lock().map_err(|_| fmt::Error)?;
    write!(f, "items={:?} completed={} error={:?}", received.items, received.completed, received.error)
  }
}

impl Subscriber<i32> for CollectingSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    self.update(|received| received.subscription = Some(subscription));
    Ok(())
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    self.update(|received| received.items.push(element));
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.update(|received| received.error = Some(error.to_string()));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.update(|received| received.completed = true);
    Ok(())
  }
}

fn stream_error(error: StreamError) -> io::Error {
  io::Error::other(error.to_string())
}

fn run_single_source(system: &mut ActorSystem, mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let subscriber = Arc::new(CollectingSubscriber::default());
  let graph = Source::single(42_i32).to(Sink::from_subscriber(subscriber.clone()));
  graph.run(mat).map_err(stream_error)?;

  subscriber.request(1, system)?;
  writeln!(out, "single: {subscriber}")
}

fn run_vec_with_flow(system: &mut ActorSystem, mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let scale = Flow::from_function(|value: i32| value * 10).named("scale-x10");
  let source = Source::from_vec(vec![1_i32, 2, 3, 4]).via(scale);
  let publisher = source.run_with(&Sink::as_publisher(false), mat).map_err(stream_error)?;
  let subscriber = Arc::new(CollectingSubscriber::default());
  publisher.subscribe(subscriber.clone()).map_err(stream_error)?;

  subscriber.request(2, system)?;
  writeln!(out, "flow(scale-x10) after request(2): {subscriber}")?;

  subscriber.request(2, system)?;
  writeln!(out, "flow(scale-x10) after request(2): {subscriber}")
}

fn run_failing_source(system: &mut ActorSystem, mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let subscriber = Arc::new(CollectingSubscriber::default());
  let source = Source::from_vec_then_fail(vec![7_i32, 8], StreamError::from_message("upstream boom"));
  source.run_with(&Sink::from_subscriber(subscriber.clone()), mat).map_err(stream_error)?;

  subscriber.request(4, system)?;
  writeln!(out, "failing: {subscriber}")
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut system = ActorSystem::with_setup("StreamQuickstart", Arc::new(ChannelBoundary::new()), setup);
  let supervisor = StreamSupervisor::start(&system).map_err(io::Error::other)?;
  let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);
  run_single_source(&mut system, &mat, out)?;
  run_vec_with_flow(&mut system, &mat, out)?;
  run_failing_source(&mut system, &mat, out)?;

  mat.shutdown();
  writeln!(out, "materializer: is_shutdown={} retained={}", mat.is_shutdown(), mat.retained_count())
}

fn main() -> io::Result<()> {
  run_example(run)
}
