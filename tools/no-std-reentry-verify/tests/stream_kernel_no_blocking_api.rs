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
  mod held_scheduler;

  pub(super) use held_scheduler::HeldScheduler;
}

#[cfg(not(feature = "std"))]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
#[cfg(not(feature = "std"))]
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
#[cfg(not(feature = "std"))]
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{ActorOutputBoundary, Subscriber, Subscription},
  dsl::{Flow, Sink, Source},
  error::{AbruptTerminationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  operators::{recover::RecoverSource, sink::ForeachSink, FlowStage, MapStage, SinkStage, SourceStage},
  stage::{CreateContext, MaterializationEnv},
  stage_actor::StreamSupervisor,
};
#[cfg(not(feature = "std"))]
use fraktor_stream_kernel::kernel::stage::CancellationStrategy;
use no_std_reentry_verify::system;
#[cfg(not(feature = "std"))]
use support::HeldScheduler;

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
  let mut actor_system = system("StreamShutdownNoStd");
  let mat = materializer(&actor_system);
  actor_system.run_until_idle();
  let subscribers = [Arc::new(Seen::default()), Arc::new(Seen::default()), Arc::new(Seen::default())];
  let [first, second, direct] = &subscribers;
  for subscriber in [first, second] {
    let publisher =
      Source::<i32, _>::never().run_with(&Sink::as_publisher(true), &mat).expect("the stream with a publisher runs");
    publisher.subscribe(subscriber.clone()).expect("subscribe");
  }
  Source::from_publisher(ActorOutputBoundary::new())
    .run_with(&Sink::from_subscriber(direct.clone()), &mat)
    .expect("the stream without a stage runs");
  actor_system.run_until_idle();
  mat.shutdown();
  mat.shutdown();
  actor_system.run_until_idle();
  for subscriber in &subscribers {
    assert_eq!(*subscriber.0.lock().expect("lock"), ["abrupt"]);
  }
  assert_eq!(mat.retained_count(), 0);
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
  fn close(&self) {}
}

/// Retains its downstream subscription so a test can cancel it directly.
#[cfg(not(feature = "std"))]
#[derive(Default)]
struct SubscriptionHolder(Mutex<Option<Arc<dyn Subscription>>>);

#[cfg(not(feature = "std"))]
impl Subscriber<i32> for SubscriptionHolder {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    *self.0.lock().expect("lock") = Some(subscription.clone());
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

/// `CancellationStrategy::AfterDelay` schedules its deferred cancellation task on the system's
/// `Scheduler` (`GraphStage.scala:775-789`), so it materializes and runs on a `no_std` host
/// without a platform clock.
#[cfg(not(feature = "std"))]
#[test]
fn a_delayed_cancellation_runs_on_the_scheduler_without_a_clock() {
  let scheduler = HeldScheduler::default();
  let mut actor_system = ActorSystem::with_setup("StreamNoClock", Arc::new(ClocklessBoundary), scheduler.setup());
  let supervisor = StreamSupervisor::start(&actor_system).expect("stream supervisor");
  assert!(supervisor.clock().is_none(), "ClocklessBoundary provides no platform clock");
  let mat = StreamMaterializer::defaults().with_supervisor(&supervisor);

  let upstream = ActorOutputBoundary::<i32>::new();
  let cancels = Arc::new(AtomicUsize::new(0));
  let observed = Arc::clone(&cancels);
  upstream.set_signal_hooks(
    Arc::new(|_| {}),
    Arc::new(move || {
      observed.fetch_add(1, Ordering::SeqCst);
    }),
  );

  let delay = Duration::from_secs(1);
  let delayed = CancellationStrategy::after_delay(delay, CancellationStrategy::CompleteStage);
  let holder = Arc::new(SubscriptionHolder::default());
  Source::from_publisher(upstream)
    .via(Flow::from_function(|n| n))
    .with_attributes(Attributes::cancellation_strategy(delayed))
    .run_with(&Sink::from_subscriber(holder.clone()), &mat)
    .expect("AfterDelay materializes using the system scheduler without a platform clock");

  actor_system.run_until_idle();
  let subscription = holder.0.lock().expect("lock").clone().expect("downstream subscription");
  assert_eq!(scheduler.live(delay), 0);
  assert_eq!(cancels.load(Ordering::SeqCst), 0);

  subscription.cancel().expect("cancel downstream");
  actor_system.run_until_idle();
  assert_eq!(scheduler.live(delay), 1, "AfterDelay schedules one task on the system scheduler");
  assert_eq!(cancels.load(Ordering::SeqCst), 0, "upstream stays open until the delayed cancellation task fires");

  scheduler.run(delay);
  actor_system.run_until_idle();
  assert_eq!(cancels.load(Ordering::SeqCst), 1, "firing the scheduled task cancels upstream");
  assert_eq!(scheduler.live(delay), 0, "no delayed cancellation task remains");
}
