// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! #396: `fraktor-stream-kernel` must not force `fraktor-actor-kernel/blocking-api`
//! on non-ask `no_std` consumers.

#[cfg(not(feature = "std"))]
mod support {
  mod idle_scheduler;

  pub(super) use idle_scheduler::IdleScheduler;
}

use std::sync::{Arc, Mutex};
#[cfg(not(feature = "std"))]
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
#[cfg(not(feature = "std"))]
use fraktor_actor_kernel::kernel::{executor::ShardBoundary, message::Envelope};
#[cfg(not(feature = "std"))]
use fraktor_stream_kernel::kernel::stage::CancellationStrategy;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{Publisher, Subscriber, Subscription},
  dsl::{Flow, Sink, Source},
  error::{AbruptTerminationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  operators::{recover::RecoverSource, sink::ForeachSink, FlowStage, MapStage, SinkStage, SourceStage},
  stage::{CreateContext, MaterializationEnv},
  stage_actor::StreamSupervisor,
};
use no_std_reentry_verify::system;
#[cfg(not(feature = "std"))]
use support::IdleScheduler;

/// The signals of a stream as text.
#[derive(Default)]
struct Seen(Mutex<Vec<String>>);

impl Seen {
  fn push(&self, signal: String) {
    self.0.lock().expect("lock").push(signal);
  }
}

impl Subscriber<i32> for Seen {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(i64::MAX)
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    self.push(element.to_string());
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    if error.downcast_ref::<AbruptTerminationError>().is_some() {
      self.push("abrupt".to_owned());
      return Err(StreamError::from_message("shutdown callback rejected termination"));
    }
    self.push(error.to_string());
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.push("complete".to_owned());
    Ok(())
  }
}

#[test]
fn shutdown_continues_after_returned_subscriber_errors_without_unwinding() {
  let mat = StreamMaterializer::defaults();
  let first = mat.create_fanout_publisher(&Attributes::none()).expect("first publisher");
  let second = mat.create_fanout_publisher(&Attributes::none()).expect("second publisher");
  let subscribers = [Arc::new(Seen::default()), Arc::new(Seen::default()), Arc::new(Seen::default())];
  for (publisher, subscriber) in [&first, &first, &second].into_iter().zip(&subscribers) {
    publisher.subscribe(subscriber.clone()).expect("subscribe");
  }
  mat.shutdown();
  mat.shutdown();
  for subscriber in subscribers {
    assert_eq!(*subscriber.0.lock().expect("lock"), ["abrupt"]);
  }
  assert_eq!(mat.retained_count(), 0);
  assert_eq!((first.subscriber_count(), second.subscriber_count()), (0, 0));
}

fn materializer(system: &ActorSystem) -> StreamMaterializer {
  let supervisor = StreamSupervisor::start(system).expect("stream supervisor");
  StreamMaterializer::defaults().with_supervisor(&supervisor)
}

#[test]
fn stream_kernel_runs_with_host_only_execution_host() {
  // Starting an ActorSystem references the deadline timer symbol if
  // `fraktor-actor-kernel/blocking-api` is enabled. Under default features of
  // `no-std-reentry-verify`, `TestExecutionHost` is registered with
  // `define_execution_host!(TestExecutionHost)` (no deadline host), so linking
  // succeeds only when `fraktor-stream-kernel` does not pull in `blocking-api`.
  let actor_system = system("StreamKernelNoBlockingApi");
  assert_eq!(actor_system.name(), "StreamKernelNoBlockingApi");

  let collected = Arc::new(Mutex::new(Vec::new()));
  let sink_collected = Arc::clone(&collected);

  let attributes = Attributes::none();
  let env = MaterializationEnv::default();
  let cx = CreateContext::new(&attributes, &env);
  let (source, _) =
    RecoverSource::from_vec(vec![1_i32, 2, 3]).create_logic_and_materialized_value(0, &cx).expect("source");
  let (flow, _) = MapStage::new(|n: i32| n * 10).create_logic_and_materialized_value(0, 1, &cx).expect("flow");
  let (sink, completion) = ForeachSink::new(move |n: i32| {
    sink_collected.lock().expect("lock").push(n);
  })
  .create_logic_and_materialized_value(1, &cx)
  .expect("sink");

  let mut interpreter = GraphInterpreter::new(
    vec![source, flow, sink],
    vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
  );
  interpreter.init();
  let steps = interpreter.execute(100);
  assert!(steps > 0, "interpreter should execute stream events");
  assert!(completion.is_completed(), "sink should complete");
  assert_eq!(*collected.lock().expect("lock"), vec![10, 20, 30]);
}

/// A DSL stream runs on the actors of a system that has no `std`: its caller drives them.
#[test]
fn dsl_stream_runs_on_actors_without_std() {
  let mut actor_system = system("StreamDslNoStd");
  let materializer = materializer(&actor_system);
  let seen = Arc::new(Seen::default());
  Source::from_vec(vec![1_i32, 2])
    .via(Flow::from_function(|n| n * 10))
    .run_with(&Sink::from_subscriber(seen.clone()), &materializer)
    .expect("the stream runs");
  assert!(seen.0.lock().expect("lock").is_empty(), "nothing runs on the thread that materializes");
  actor_system.run_until_idle();
  assert_eq!(*seen.0.lock().expect("lock"), ["10", "20", "complete"]);
}

/// A boundary that reports no platform time. A system starts on it only with a
/// scheduler of its own, and then has no clock for its streams.
#[cfg(not(feature = "std"))]
struct ClocklessBoundary;

#[cfg(not(feature = "std"))]
impl ShardBoundary for ClocklessBoundary {
  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}
}

/// Only a clock can end `CancellationStrategy::AfterDelay`, and this host has none.
#[cfg(not(feature = "std"))]
#[test]
fn a_delayed_cancellation_needs_a_clock() {
  let actor_system = ActorSystem::with_setup("StreamNoClock", Arc::new(ClocklessBoundary), IdleScheduler::setup());
  let delayed = CancellationStrategy::after_delay(Duration::from_secs(1), CancellationStrategy::CompleteStage);
  let error = Source::from_vec(vec![1_i32])
    .with_attributes(Attributes::cancellation_strategy(delayed))
    .run_with(&Sink::from_subscriber(Arc::new(Seen::default())), &materializer(&actor_system))
    .expect_err("no clock ends the delay");
  assert!(error.to_string().contains("AfterDelay"), "{error}");
}
