// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ports of Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatchFailureReportingSpec.scala`,
//! and what a send reports when the executor rejects its mailbox twice
//! (`Dispatcher.scala:146-171`, `actor/dungeon/Dispatch.scala:136-179`, #2398).
//!
//! The original swaps `Console.out` inside each reporting thread to read
//! what the report printed. Rust has no standard output scoped to a thread,
//! so each case that reads the output runs again in a child process of this
//! test binary and reads the child's standard output; the counts it can
//! see in-process are checked in the child.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::mem;
use std::num::NonZeroUsize;
use std::panic::{self, AssertUnwindSafe};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{
  configuration::LoggingSettings, ActorSystem, RejectedExecutionError,
};
use fraktor_actor_kernel::kernel::actor::deploy::{DefaultResizer, GroupKind};
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent, LogLevel, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, FailureCause, GuardianSupervisorStrategy, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Identify, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatchFailureReporting, DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput,
  DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::{GroupRouterConfig, PoolKind, RouterConfig};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};

use std::env;
const CHILD_ENV: &str = "FRAKTOR_DISPATCH_FAILURE_REPORTING_SPEC_CHILD";
const WAIT_LIMIT: Duration = Duration::from_secs(10);

struct SubscriberFailed;

fn system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

fn stream(system: &ActorSystem) -> EventStream {
  EventStream::new(system.downgrade(), false)
}

fn error(message: &str) -> Error {
  Error::new(String::from("test"), 0, message)
}

/// Stands in for the original's `MinimalActorRef` whose `!` runs `on_error`:
/// a function reference runs its handler before the sender returns.
fn error_subscriber(system: &mut ActorSystem, name: &str, on_error: impl Fn() + Send + Sync + 'static) -> ActorRef {
  system.function_ref(name, move |_, _| on_error())
}

fn subscribe(stream: &EventStream, subscriber: &ActorRef) {
  assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<Error>()), "the subscription is new");
}

fn unsubscribe(stream: &EventStream, subscriber: &ActorRef) {
  assert!(stream.unsubscribe(Some(subscriber.clone()), EventClass::of::<Error>()), "the subscription is removed");
}

fn exact_test_name(fn_name: &str) -> String {
  let module = module_path!();
  match module.split_once("::") {
    | Some((_, rest)) => format!("{rest}::{fn_name}"),
    | None => fn_name.to_string(),
  }
}

/// Runs `case` in a child process of this binary and returns the child's
/// standard output; in the child itself it runs `body` and returns `None`.
fn standard_out_of(case: &str, body: impl FnOnce()) -> Option<String> {
  if env::var_os(CHILD_ENV).is_some() {
    body();
    return None;
  }
  let target = exact_test_name(case);
  let child = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &target, "--test-threads=1", "--nocapture"])
    .env(CHILD_ENV, "1")
    .output()
    .expect("the test binary runs again");
  let stdout = String::from_utf8_lossy(&child.stdout).into_owned();
  let stderr = String::from_utf8_lossy(&child.stderr);
  assert!(child.status.success(), "the child run failed ({}):\n{stdout}\n{stderr}", child.status);
  assert!(stdout.contains("1 passed"), "the child run did not run the case:\n{stdout}\n{stderr}");
  Some(stdout)
}

fn wait_until(condition: impl Fn() -> bool) -> bool {
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(WAIT_LIMIT);
  while !condition() {
    if Instant::now() >= deadline {
      return false;
    }
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
  }
  true
}

// Original L183-210 ("send a nested failure to stdout even when it crosses
// event streams").
#[test]
fn send_a_nested_failure_to_stdout_even_when_it_crosses_event_streams() {
  let stdout = standard_out_of("send_a_nested_failure_to_stdout_even_when_it_crosses_event_streams", || {
    let mut system = system("DispatchFailureReportingSpec");
    let event_stream = stream(&system);
    let nested_event_stream = stream(&system);
    let deliveries = Arc::new(AtomicUsize::new(0));
    let nested_deliveries = Arc::new(AtomicUsize::new(0));
    let reentrant = {
      let deliveries = Arc::clone(&deliveries);
      let nested_event_stream = nested_event_stream.clone();
      error_subscriber(&mut system, "reentrant", move || {
        deliveries.fetch_add(1, Ordering::SeqCst);
        DispatchFailureReporting::report(&nested_event_stream, error("nested failure"));
      })
    };
    subscribe(&event_stream, &reentrant);
    let nested = {
      let nested_deliveries = Arc::clone(&nested_deliveries);
      error_subscriber(&mut system, "nested", move || {
        nested_deliveries.fetch_add(1, Ordering::SeqCst);
      })
    };
    subscribe(&nested_event_stream, &nested);

    DispatchFailureReporting::report(&event_stream, error("outer failure"));
    assert_eq!(deliveries.load(Ordering::SeqCst), 1);
    assert_eq!(nested_deliveries.load(Ordering::SeqCst), 0);

    DispatchFailureReporting::report(&event_stream, error("second outer failure"));
    assert_eq!(deliveries.load(Ordering::SeqCst), 2);
    assert_eq!(nested_deliveries.load(Ordering::SeqCst), 0);
  });
  if let Some(stdout) = stdout {
    assert_eq!(stdout.lines().filter(|line| line.contains("nested failure")).count(), 2, "{stdout}");
  }
}

// Original L212-229 ("release the guard when an EventStream subscriber
// throws").
#[test]
fn release_the_guard_when_an_event_stream_subscriber_throws() {
  let mut system = system("DispatchFailureReportingSpec");
  let event_stream = stream(&system);
  let subscriber = error_subscriber(&mut system, "throwing", || panic::panic_any(SubscriberFailed));
  subscribe(&event_stream, &subscriber);

  let caught = panic::catch_unwind(AssertUnwindSafe(|| {
    DispatchFailureReporting::report(&event_stream, error("outer failure"));
  }))
  .expect_err("the subscriber's panic reaches the reporter");
  assert!(caught.is::<SubscriberFailed>(), "the subscriber's own panic comes back");

  unsubscribe(&event_stream, &subscriber);
  let deliveries = Arc::new(AtomicUsize::new(0));
  let counting = {
    let deliveries = Arc::clone(&deliveries);
    error_subscriber(&mut system, "counting", move || {
      deliveries.fetch_add(1, Ordering::SeqCst);
    })
  };
  subscribe(&event_stream, &counting);
  DispatchFailureReporting::report(&event_stream, error("outer failure"));
  assert_eq!(deliveries.load(Ordering::SeqCst), 1);
}

// Original L231-287 ("keep concurrent reports and their nested stdout
// output isolated"). The original's checks that `Console.out` and
// `System.out` are left as they were have nothing to compare in Rust,
// where no report swaps the standard output.
#[test]
fn keep_concurrent_reports_and_their_nested_stdout_output_isolated() {
  const THREAD_COUNT: usize = 16;
  let stdout = standard_out_of("keep_concurrent_reports_and_their_nested_stdout_output_isolated", || {
    let mut system = system("DispatchFailureReportingSpec");
    let event_stream = stream(&system);
    let entered = Arc::new(AtomicUsize::new(0));
    let proceed = Arc::new(AtomicBool::new(false));
    let deliveries = Arc::new(AtomicUsize::new(0));
    let subscriber = {
      let (entered, proceed, deliveries) = (Arc::clone(&entered), Arc::clone(&proceed), Arc::clone(&deliveries));
      let event_stream = event_stream.clone();
      error_subscriber(&mut system, "blocking", move || {
        deliveries.fetch_add(1, Ordering::SeqCst);
        entered.fetch_add(1, Ordering::SeqCst);
        assert!(wait_until(|| proceed.load(Ordering::SeqCst)), "the reporters are released");
        let name = thread::current().name().unwrap_or_default().to_string();
        DispatchFailureReporting::report(&event_stream, error(&format!("nested failure on {name}")));
      })
    };
    subscribe(&event_stream, &subscriber);
    let threads: Vec<_> = (0..THREAD_COUNT)
      .map(|i| {
        let event_stream = event_stream.clone();
        thread::Builder::new()
          .name(format!("dispatch-failure-reporter-{i}"))
          .spawn(move || DispatchFailureReporting::report(&event_stream, error("concurrent failure")))
          .expect("the reporting thread starts")
      })
      .collect();

    // Every publish stays in flight until all threads have entered the
    // subscriber, so a guard shared by all threads would divert all but one.
    let all_entered = wait_until(|| entered.load(Ordering::SeqCst) == THREAD_COUNT);
    let delivered = deliveries.load(Ordering::SeqCst);
    proceed.store(true, Ordering::SeqCst);
    for thread in threads {
      thread.join().expect("the reporting thread ends without a panic");
    }
    unsubscribe(&event_stream, &subscriber);
    assert!(all_entered, "all {THREAD_COUNT} reports entered the subscriber, {delivered} did");
    assert_eq!(delivered, THREAD_COUNT);
  });
  if let Some(stdout) = stdout {
    let nested: Vec<&str> = stdout.lines().filter(|line| line.contains("nested failure on")).collect();
    assert_eq!(nested.len(), THREAD_COUNT, "{stdout}");
    for i in 0..THREAD_COUNT {
      let own = format!("nested failure on dispatch-failure-reporter-{i}");
      assert_eq!(nested.iter().filter(|line| line.ends_with(&own)).count(), 1, "{own} in {stdout}");
    }
  }
}

const REJECTED_TWICE: &str = "registerForExecution was rejected twice!";
const TASK_REJECTED_TWICE: &str = "executeTask was rejected twice!";
const SWALLOWING: &str = "swallowing exception during message send";
const UNCAUGHT: &str = "Uncaught error from thread";
const DISPATCHER: &str = "org.apache.pekko.dispatch.Dispatcher";
/// The path of the second top-level actor, which the first upstream case logs to.
const LOGGER: &str = "fraktor://DispatchFailureReportingSpec/user/$b";
const REJECTING_DISPATCHER: &str = "rejecting-dispatcher";

/// The switch and the count of the original's `RejectingExecutorConfigurator`.
#[derive(Clone, Default)]
struct Rejecting {
  rejecting: Arc<AtomicBool>,
  /// How many tasks it still takes while it rejects.
  accepts: Arc<AtomicUsize>,
  pending_tasks: Arc<AtomicUsize>,
  refusals: Arc<AtomicUsize>,
}

impl Rejecting {
  fn set(&self, rejecting: bool) {
    self.rejecting.store(rejecting, Ordering::SeqCst);
  }

  fn rejects_next(&self) -> bool {
    self.rejecting.load(Ordering::SeqCst)
      && self.accepts.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_err()
  }

  /// Waits until the executor has finished every task, after which the
  /// mailboxes it ran are idle.
  fn await_idle(&self) {
    assert!(wait_until(|| self.pending_tasks.load(Ordering::SeqCst) == 0), "the executor finishes its tasks");
  }
}

/// A pool that can be switched into rejecting every task.
struct RejectingExecutor {
  underlying: Box<dyn DispatcherExecutor>,
  switch: Rejecting,
}

impl DispatcherExecutor for RejectingExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.switch.rejects_next() {
      let refusal = self.switch.refusals.fetch_add(1, Ordering::SeqCst) + 1;
      return Err(RejectedExecution::new(task).with_cause(format!("refusal {refusal}").into()).into());
    }
    self.switch.pending_tasks.fetch_add(1, Ordering::SeqCst);
    let pending = PendingTask(Arc::clone(&self.switch.pending_tasks));
    self.underlying.execute(Runnable::new(move || {
      let _pending = pending;
      task.run();
    }))
  }

  fn shutdown(&self) {
    self.underlying.shutdown();
  }
}

/// One accepted task, counted until it ends, unwinds, or is dropped.
struct PendingTask(Arc<AtomicUsize>);

impl Drop for PendingTask {
  fn drop(&mut self) {
    self.0.fetch_sub(1, Ordering::SeqCst);
  }
}

impl DispatcherExecutorFactory for Rejecting {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    let underlying = pool(4).create(name);
    Box::new(RejectingExecutor { underlying, switch: self.clone() })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

fn pool(threads: usize) -> ThreadPoolExecutorFactory {
  ThreadPoolExecutorFactory::new(NonZeroUsize::new(threads).expect("a pool has threads"))
}

/// A system on `dispatchers` whose only logger is the standard output one.
/// It prints what the event stream publishes on the spot. The default logger
/// is an actor, whose own dispatch would be rejected and reported too.
fn pooled_system(dispatchers: Dispatchers, failed: Directive) -> ActorSystem {
  pooled_system_with(dispatchers, failed, LoggingSettings::defaults())
}

fn pooled_system_with(dispatchers: Dispatchers, failed: Directive, logging: LoggingSettings) -> ActorSystem {
  let setup = ActorSystemSetup::empty()
    .with_setup(logging)
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(GuardianSupervisorStrategy::new(move || {
      SupervisorStrategy::one_for_one(10).with_decider(move |_, _| failed)
    }))
    .with_setup(dispatchers);
  let system = ActorSystem::with_setup("DispatchFailureReportingSpec", Arc::new(ChannelBoundary::new()), setup);
  await_system_children(&system);
  system
}

/// Waits until `/system` has started the children that the start of the system gave
/// it. It starts them on its own dispatcher (`ActorCell.scala:711-733`), so the dead
/// letter listener may reach the default dispatcher after the constructor has
/// returned, and an executor that rejects by then fails `/system`.
fn await_system_children(system: &ActorSystem) {
  let answer = system.system_guardian().ask(Identify::new(None::<()>));
  answer.try_await_result(TestTimeFactor::from_env().dilated(WAIT_LIMIT)).expect("`/system` answers");
}

/// The system of the original: its default dispatcher can reject.
fn rejecting_system(rejecting: &Rejecting) -> ActorSystem {
  let factory = Arc::new(rejecting.clone());
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
  pooled_system(dispatchers, Directive::Restart)
}

/// Counts the messages it receives.
struct Counting {
  received: Arc<AtomicUsize>,
}

impl Actor for Counting {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.received.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// Starts an actor that counts its messages, as the original's `echoActor`:
/// it has handled a first message, and its mailbox is idle.
fn echo_actor(system: &mut ActorSystem, rejecting: &Rejecting) -> (ActorRef, Arc<AtomicUsize>) {
  let received = Arc::new(AtomicUsize::new(0));
  let props = {
    let received = Arc::clone(&received);
    Props::new(move || Counting { received: Arc::clone(&received) })
  };
  let actor = system.actor_of(props);
  actor.tell("warmup", system.dead_letters());
  assert!(wait_until(|| received.load(Ordering::SeqCst) == 1), "the actor handles the first message");
  rejecting.await_idle();
  (actor, received)
}

type Reports = Arc<Mutex<Vec<(String, String)>>>;

/// Records the source and the message of each dispatch failure published to
/// the event stream of `system`, in order.
fn record_reports(system: &mut ActorSystem) -> Reports {
  let reports = Reports::default();
  let recorder = {
    let reports = Arc::clone(&reports);
    system.function_ref("recorder", move |_, message| {
      let Some(error) = message.downcast_ref::<Error>() else { return };
      let reported = |text: &&str| [REJECTED_TWICE, SWALLOWING, UNCAUGHT].iter().any(|report| text.starts_with(report));
      let Some(text) = error.message().filter(reported) else { return };
      reports.lock().unwrap().push((error.log_source().to_string(), text.to_string()));
    })
  };
  subscribe(&system.event_stream(), &recorder);
  reports
}

/// The two reports of one rejected send to `receiver`, in Pekko's order.
fn rejected_send(receiver: &ActorRef) -> [(String, String); 2] {
  [(String::from(DISPATCHER), String::from(REJECTED_TWICE)), (receiver.path().to_string(), String::from(SWALLOWING))]
}

// Original L128-160 ("not recurse into a StackOverflowError"). The report
// names the logger whose own dispatch was rejected too, so the test also
// checks that line.
#[test]
fn not_recurse_into_a_stack_overflow_error() {
  let stdout = standard_out_of("not_recurse_into_a_stack_overflow_error", || {
    let rejecting = Rejecting::default();
    let mut system = rejecting_system(&rejecting);
    let (actor, _) = echo_actor(&mut system, &rejecting);
    let (logger, _) = echo_actor(&mut system, &rejecting);
    let published = Arc::new(AtomicUsize::new(0));
    let counter = {
      let (published, sender) = (Arc::clone(&published), system.dead_letters());
      let logger = logger.clone();
      error_subscriber(&mut system, "errorSubscriber", move || {
        published.fetch_add(1, Ordering::SeqCst);
        logger.tell("log error", sender.clone());
      })
    };
    subscribe(&system.event_stream(), &counter);
    rejecting.await_idle();

    rejecting.set(true);
    actor.tell("hello", system.dead_letters());
    rejecting.set(false);
    unsubscribe(&system.event_stream(), &counter);

    assert_eq!(published.load(Ordering::SeqCst), 2, "the two reports of the send reach the event stream");
    assert_eq!(logger.path().to_string(), LOGGER);
  });
  if let Some(stdout) = stdout {
    let rejected = stdout.lines().filter(|line| line.contains(REJECTED_TWICE)).count();
    let nested = stdout.lines().filter(|line| line.contains(SWALLOWING) && line.contains(LOGGER)).count();
    assert_eq!(rejected, 3, "the send's own report and one nested in each of its two reports: {stdout}");
    assert_eq!(nested, 2, "each nested rejection names the logger {LOGGER}: {stdout}");
  }
}

// Original L162-180 ("still dispatch normally once the executor accepts
// again").
#[test]
fn still_dispatch_normally_once_the_executor_accepts_again() {
  let rejecting = Rejecting::default();
  let mut system = rejecting_system(&rejecting);
  let (rejected, _) = echo_actor(&mut system, &rejecting);

  rejecting.set(true);
  rejected.tell("hello", system.dead_letters());
  rejecting.set(false);

  // `echo_actor` waits until the fresh actor has handled a message.
  echo_actor(&mut system, &rejecting);
}

/// A message whose mailbox is rejected twice publishes the dispatcher's
/// report and then one that names the receiving actor
/// (`Dispatch.scala:136-149`, `:172-179`).
#[test]
fn a_rejected_message_names_its_receiver_after_the_dispatcher() {
  let rejecting = Rejecting::default();
  let mut system = rejecting_system(&rejecting);
  let reports = record_reports(&mut system);
  let (actor, _) = echo_actor(&mut system, &rejecting);

  rejecting.set(true);
  actor.tell("hello", system.dead_letters());
  rejecting.set(false);

  assert_eq!(*reports.lock().unwrap(), rejected_send(&actor));
}

/// A guardian has a mailbox on the internal dispatcher
/// (`ActorRefProvider.scala:320-378`, `:541-606`), so a rejected send to one is
/// reported as the send to any other actor is (`Dispatch.scala:136-149`), and the
/// next message runs the mailbox again.
#[test]
fn a_rejected_message_to_a_guardian_names_it_after_the_dispatcher() {
  let rejecting = Rejecting::default();
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(1)), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(rejecting.clone()), Throughput::new(5));
  let mut system = pooled_system(dispatchers, Directive::Restart);
  let reports = record_reports(&mut system);
  for guardian in [system.guardian(), system.system_guardian()] {
    rejecting.await_idle();
    rejecting.set(true);
    guardian.tell("hello", system.dead_letters());
    rejecting.set(false);
    assert_eq!(mem::take(&mut *reports.lock().unwrap()), rejected_send(&guardian));

    let answer = guardian.ask(Identify::new(None::<()>));
    answer.try_await_result(TestTimeFactor::from_env().dilated(WAIT_LIMIT)).expect("the guardian answers again");
  }
}

/// The guardians do not run on the default dispatcher, so they start an actor of
/// another dispatcher while the executor of the default one rejects
/// (`ActorRefProvider.scala:568-571`).
#[test]
fn the_rejections_of_the_default_dispatcher_do_not_reach_the_guardians() {
  const WORKERS: &str = "workers";
  let rejecting = Rejecting::default();
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(rejecting.clone()), Throughput::new(5))
    .with_executor(WORKERS, Arc::new(pool(1)), Throughput::new(5));
  let mut system = pooled_system(dispatchers, Directive::Restart);
  let reports = record_reports(&mut system);
  rejecting.await_idle();

  rejecting.set(true);
  let received = Arc::new(AtomicUsize::new(0));
  let worker = {
    let received = Arc::clone(&received);
    system.actor_of(Props::new(move || Counting { received: Arc::clone(&received) }).with_dispatcher(WORKERS))
  };
  worker.tell("hello", system.dead_letters());
  let handled = wait_until(|| received.load(Ordering::SeqCst) == 1);
  rejecting.set(false);

  assert!(handled, "the guardian starts the actor while the default dispatcher rejects");
  assert_eq!(*reports.lock().unwrap(), []);
}

/// Why the executor refused, as the cause of each report that starts with `text` says.
fn record_reasons(system: &mut ActorSystem, text: &'static str) -> Arc<Mutex<Vec<Option<String>>>> {
  let reasons = Arc::new(Mutex::new(Vec::new()));
  let recorder = {
    let reasons = Arc::clone(&reasons);
    system.function_ref("reasons", move |_, message| {
      let reported = |error: &&Error| error.message().is_some_and(|message| message.starts_with(text));
      let Some(error) = message.downcast_ref::<Error>().filter(reported) else { return };
      let reason = error.with_cause_ref(|refused: &RejectedExecution| refused.cause().map(ToString::to_string));
      reasons.lock().unwrap().push(reason.expect("nobody else reads the cause").flatten());
    })
  };
  subscribe(&system.event_stream(), &recorder);
  reasons
}

/// The report of a mailbox carries the refusal of the second attempt, and why the
/// executor refused (`Dispatcher.scala:159-165`).
#[test]
fn a_rejected_run_reports_why_the_executor_refused_it_the_second_time() {
  let rejecting = Rejecting::default();
  let mut system = rejecting_system(&rejecting);
  let reasons = record_reasons(&mut system, REJECTED_TWICE);
  let (actor, _) = echo_actor(&mut system, &rejecting);

  rejecting.set(true);
  actor.tell("hello", system.dead_letters());
  actor.tell("hello again", system.dead_letters());
  rejecting.set(false);

  let expected = ["refusal 2", "refusal 4"].map(|reason| Some(reason.to_string()));
  assert_eq!(*reasons.lock().unwrap(), expected);
}

/// The cell of the receiver reports the very refusal that the dispatcher has thrown,
/// which is the one of the second attempt (`actor/dungeon/Dispatch.scala:136-149`).
#[test]
fn a_rejected_message_reports_why_the_executor_refused_its_mailbox() {
  let rejecting = Rejecting::default();
  let mut system = rejecting_system(&rejecting);
  let reasons = record_reasons(&mut system, SWALLOWING);
  let (actor, _) = echo_actor(&mut system, &rejecting);

  rejecting.set(true);
  actor.tell("hello", system.dead_letters());
  actor.tell("hello again", system.dead_letters());
  rejecting.set(false);

  let expected = ["refusal 2", "refusal 4"].map(|reason| Some(reason.to_string()));
  assert_eq!(*reasons.lock().unwrap(), expected);
}

/// The uncaught exception handler gets the refusal of the second attempt
/// (`Mailbox.scala:262-272`, `ActorSystem.scala:875-880`).
#[test]
fn a_rejection_at_the_end_of_a_run_is_logged_with_the_reason_of_the_executor() {
  let (_, _, reasons) = reports_of_a_rejected_next_run(LogLevel::Error);
  assert_eq!(reasons, [Some("refusal 2".to_string())]);
}

/// The report of a task carries the refusal of the first attempt, and the caller gets the
/// second one (`Dispatcher.scala:103-118`).
#[test]
fn a_rejected_task_reports_why_the_executor_refused_it_the_first_time() {
  let rejecting = Rejecting::default();
  let mut system = rejecting_system(&rejecting);
  let reasons = record_reasons(&mut system, TASK_REJECTED_TWICE);
  let context = system.execution_context();

  rejecting.set(true);
  let refused = context.execute(Box::new(|| {}));
  rejecting.set(false);

  let Err(ExecutionFailure::Rejected(refusal)) = refused else { panic!("the refusal reaches the caller") };
  assert_eq!(refusal.cause().map(ToString::to_string).as_deref(), Some("refusal 2"));
  assert_eq!(*reasons.lock().unwrap(), [Some("refusal 1".to_string())]);
}

/// Holds its first message until the test lets it go, and names the thread it
/// ran on.
struct Holding {
  held_on: Arc<Mutex<Option<String>>>,
  release: Arc<AtomicBool>,
  received: Arc<AtomicUsize>,
}

impl Actor for Holding {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    if self.received.fetch_add(1, Ordering::SeqCst) == 0 {
      *self.held_on.lock().unwrap() = thread::current().name().map(ToString::to_string);
      assert!(wait_until(|| self.release.load(Ordering::SeqCst)), "the test releases the actor");
    }
    Ok(())
  }
}

/// A sender whose addressee is busy wakes an idle actor of the balancing team.
/// When that run is rejected twice, the send reports its addressee, as the
/// rejection leaves `teamWork` through the cell the message was sent to
/// (`BalancingDispatcher.scala:106-124`, `Dispatch.scala:172-179`).
#[test]
fn a_rejected_run_of_a_teammate_names_the_addressee_after_the_dispatcher() {
  let rejecting = Rejecting::default();
  let team = DispatcherConfig { id: REJECTING_DISPATCHER.to_string(), kind: DispatcherKind::Balancing };
  let dispatchers = Dispatchers::new(vec![team])
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5))
    .with_executor(REJECTING_DISPATCHER, Arc::new(rejecting.clone()), Throughput::new(1));
  let mut system = pooled_system(dispatchers, Directive::Restart);
  let reports = record_reports(&mut system);
  let (held_on, release) = (Arc::new(Mutex::new(None)), Arc::new(AtomicBool::new(false)));
  let busy = {
    let (held_on, release) = (Arc::clone(&held_on), Arc::clone(&release));
    let props = Props::new(move || Holding {
      held_on: Arc::clone(&held_on),
      release: Arc::clone(&release),
      received: Arc::default(),
    });
    system.actor_of(props.with_dispatcher(REJECTING_DISPATCHER))
  };
  busy.tell("held", system.dead_letters());
  assert!(wait_until(|| held_on.lock().unwrap().is_some()), "the addressee holds its first message");
  let received = Arc::new(AtomicUsize::new(0));
  let idle = {
    let received = Arc::clone(&received);
    let props = Props::new(move || Counting { received: Arc::clone(&received) });
    system.actor_of(props.with_dispatcher(REJECTING_DISPATCHER))
  };
  idle.tell("warmup", system.dead_letters());
  assert!(wait_until(|| received.load(Ordering::SeqCst) == 1), "the teammate handles the first message");
  let only_busy_runs = || rejecting.pending_tasks.load(Ordering::SeqCst) == 1;
  assert!(wait_until(only_busy_runs), "the teammate is idle");

  rejecting.set(true);
  busy.tell("for the teammate", system.dead_letters());
  rejecting.set(false);
  let reported = reports.lock().unwrap().clone();
  release.store(true, Ordering::SeqCst);

  assert_eq!(reported, rejected_send(&busy));
}

/// Counts what it receives, once the test lets its first run go on.
struct SlowStart {
  release: Arc<AtomicBool>,
  counting: Counting,
}

impl Actor for SlowStart {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    assert!(wait_until(|| self.release.load(Ordering::SeqCst)), "the test releases the actor");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.counting.receive(context, message)
  }
}

/// A balancing team with an idle member, and one that its guardian starts with a message
/// waiting, while the executor rejects.
struct StartingMember {
  system: ActorSystem,
  rejecting: Rejecting,
  reports: Reports,
  received: Arc<AtomicUsize>,
  idle: ActorRef,
  starting: ActorRef,
  /// Lets the first run of `starting` go on.
  release: Arc<AtomicBool>,
}

impl StartingMember {
  /// The executor takes the next `accepts` tasks, and rejects what comes then.
  fn new(accepts: usize) -> Self {
    let rejecting = Rejecting::default();
    let team = DispatcherConfig { id: REJECTING_DISPATCHER.to_string(), kind: DispatcherKind::Balancing };
    // `/user` runs on the internal dispatcher (`ActorRefProvider.scala:568-571`),
    // so it starts nothing while the only thread of that dispatcher is held.
    let dispatchers = Dispatchers::new(vec![team])
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(1)), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(pool(1)), Throughput::new(5))
      .with_executor(REJECTING_DISPATCHER, Arc::new(rejecting.clone()), Throughput::new(1));
    let mut system = pooled_system(dispatchers, Directive::Restart);
    let reports = record_reports(&mut system);
    let received = Arc::new(AtomicUsize::new(0));
    let idle = {
      let received = Arc::clone(&received);
      let props = Props::new(move || Counting { received: Arc::clone(&received) });
      system.actor_of(props.with_dispatcher(REJECTING_DISPATCHER))
    };
    idle.tell("warmup", system.dead_letters());
    assert!(wait_until(|| received.load(Ordering::SeqCst) == 1), "the teammate handles the first message");
    rejecting.await_idle();
    let (held_on, release_guardian) = (Arc::new(Mutex::new(None)), Arc::new(AtomicBool::new(false)));
    let holder = {
      let (held_on, release) = (Arc::clone(&held_on), Arc::clone(&release_guardian));
      let props = Props::new(move || Holding {
        held_on: Arc::clone(&held_on),
        release: Arc::clone(&release),
        received: Arc::default(),
      });
      system.actor_of(props.with_dispatcher(INTERNAL_DISPATCHER_ID))
    };
    holder.tell("held", system.dead_letters());
    assert!(wait_until(|| held_on.lock().unwrap().is_some()), "the thread of the guardian is held");

    let release = Arc::new(AtomicBool::new(false));
    let starting = {
      let (release, received) = (Arc::clone(&release), Arc::clone(&received));
      let props = Props::new(move || SlowStart {
        release: Arc::clone(&release),
        counting: Counting { received: Arc::clone(&received) },
      });
      system.actor_of(props.with_dispatcher(REJECTING_DISPATCHER))
    };
    starting.tell("kept until the start", system.dead_letters());
    rejecting.accepts.store(accepts, Ordering::SeqCst);
    rejecting.set(true);
    release_guardian.store(true, Ordering::SeqCst);
    Self { system, rejecting, reports, received, idle, starting, release }
  }
}

/// What is sent to an actor before its guardian starts it is sent again when it
/// starts (`RepointableActorRef.scala:242-243`). When that wakes an idle actor
/// of the balancing team and its run is rejected twice, the starting actor is
/// reported as the receiver (#2483). The start goes on, and the first run of the
/// actor takes the message from the queue of the team.
#[test]
fn a_rejected_run_for_a_kept_message_names_the_starting_member_after_the_dispatcher() {
  let member = StartingMember::new(1);
  let expected = rejected_send(&member.starting);
  let all_reported = wait_until(|| member.reports.lock().unwrap().len() >= expected.len());
  member.rejecting.set(false);
  member.release.store(true, Ordering::SeqCst);
  let is_handled = wait_until(|| member.received.load(Ordering::SeqCst) == 2);

  let recorded = member.reports.lock().unwrap().clone();
  assert!(all_reported, "expected {} reports, got: {recorded:?}", expected.len());
  assert_eq!(recorded, expected);
  assert!(is_handled, "the first run takes the message");
  assert!(!member.system.is_terminated(), "a rejected send leaves the start alone");
}

/// The start asks for the first run before it sends again what has waited
/// (`RepointableActorRef.scala:130-131`). When that run is rejected twice, the start ends
/// there. So only the dispatcher reports it, nothing is sent for the actor, and its guardian
/// fails (#2483, #3932).
#[test]
fn a_rejected_start_of_a_member_sends_nothing_that_it_has_kept() {
  let member = StartingMember::new(0);
  let is_reported = wait_until(|| !member.reports.lock().unwrap().is_empty());
  member.rejecting.set(false);
  // Wake the idle teammate so `/user`'s shutdown can finish stopping it.
  member.idle.tell("wake", member.system.dead_letters());
  let terminated = wait_until(|| member.system.is_terminated());

  let recorded = member.reports.lock().unwrap().clone();
  assert!(is_reported, "the dispatcher reports the rejected start");
  assert_eq!(recorded[0], (String::from(DISPATCHER), String::from(REJECTED_TWICE)));
  let starting = member.starting.path().to_string();
  assert!(recorded.iter().all(|(source, _)| *source != starting), "nothing is sent for the actor: {recorded:?}");
  assert!(terminated, "rejected attached start must fail /user guardian and terminate the system");
}

/// The next run that an actor reserves at the end of a run has no sender. Its
/// rejection reaches the uncaught exception handler of the thread, which logs
/// it for the system (`Mailbox.scala:262-272`,
/// `ForkJoinExecutorConfigurator.scala:82-96`, `ActorSystem.scala:875-880`).
/// The mailbox is idle again, and a later message runs both.
#[test]
fn a_rejection_at_the_end_of_a_run_is_logged_as_uncaught_on_its_thread() {
  let (reports, thread, _) = reports_of_a_rejected_next_run(LogLevel::Error);
  let expected = [
    (String::from(DISPATCHER), String::from(REJECTED_TWICE)),
    (
      String::from("org.apache.pekko.actor.ActorSystemImpl(DispatchFailureReportingSpec)"),
      format!("{UNCAUGHT} [{thread}]"),
    ),
  ];
  assert_eq!(reports, expected);
}

/// The system logs the uncaught rejection through its filter
/// (`ActorSystem.scala:880`, `Logging.scala:1247, 2036`), while the report of
/// the dispatcher goes to the event stream without it.
#[test]
fn a_rejection_at_the_end_of_a_run_is_not_logged_as_uncaught_with_the_log_level_off() {
  let (reports, ..) = reports_of_a_rejected_next_run(LogLevel::Off);
  assert_eq!(reports, [(String::from(DISPATCHER), String::from(REJECTED_TWICE))]);
}

/// Rejects the run that an actor reserves at the end of a run, on a system
/// with the log level `level`. Returns the reports, the name of the thread of the
/// run, and the reasons that the uncaught rejections give.
fn reports_of_a_rejected_next_run(level: LogLevel) -> (Vec<(String, String)>, String, Vec<Option<String>>) {
  let rejecting = Rejecting::default();
  let one_message_a_run = Throughput::new(1);
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(rejecting.clone()), one_message_a_run);
  let mut system =
    pooled_system_with(dispatchers, Directive::Restart, LoggingSettings::defaults().with_log_level(level));
  let reports = record_reports(&mut system);
  let reasons = record_reasons(&mut system, UNCAUGHT);
  let (held_on, release, received) =
    (Arc::new(Mutex::new(None)), Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)));
  let actor = {
    let (held_on, release, received) = (Arc::clone(&held_on), Arc::clone(&release), Arc::clone(&received));
    system.actor_of(Props::new(move || Holding {
      held_on: Arc::clone(&held_on),
      release: Arc::clone(&release),
      received: Arc::clone(&received),
    }))
  };
  actor.tell("held", system.dead_letters());
  assert!(wait_until(|| held_on.lock().unwrap().is_some()), "the actor holds the first message");
  actor.tell("left for the next run", system.dead_letters());

  rejecting.set(true);
  release.store(true, Ordering::SeqCst);
  rejecting.await_idle();
  rejecting.set(false);

  let thread = held_on.lock().unwrap().clone().expect("the thread of the run has a name");
  assert_eq!(received.load(Ordering::SeqCst), 1, "the second message waits in the idle mailbox");
  actor.tell("schedules the mailbox", system.dead_letters());
  assert!(wait_until(|| received.load(Ordering::SeqCst) == 3), "the next message runs the mailbox again");
  let reports = reports.lock().unwrap().clone();
  let reasons = reasons.lock().unwrap().clone();
  (reports, thread, reasons)
}

/// Starts one child on the dispatcher that can reject, and keeps it across a
/// restart, so that the child is restarted too.
struct Parent {
  child: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let received = Arc::new(AtomicUsize::new(0));
    let props = Props::new(move || Counting { received: Arc::clone(&received) }).with_dispatcher(REJECTING_DISPATCHER);
    *self.child.lock().unwrap() = Some(context.actor_of(props, "child").expect("the parent starts its child"));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"stop child") {
      let child = self.child.lock().unwrap().clone().expect("the parent has a child");
      context.stop(&child);
      return Ok(());
    }
    Err(ActorError::message("the parent fails"))
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Sends `message` to a parent whose failure the guardian answers with
/// `failed`, while the dispatcher of its child rejects, and expects the two
/// reports of each of the `sends` system messages the child is sent.
fn assert_rejected_system_messages(failed: Directive, message: &'static str, sends: usize) {
  let rejecting = Rejecting::default();
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5))
    .with_executor(REJECTING_DISPATCHER, Arc::new(rejecting.clone()), Throughput::new(5));
  let mut system = pooled_system(dispatchers, failed);
  let reports = record_reports(&mut system);
  let slot = Arc::new(Mutex::new(None));
  let parent = {
    let slot = Arc::clone(&slot);
    system.actor_of(Props::new(move || Parent { child: Arc::clone(&slot) }))
  };
  assert!(wait_until(|| slot.lock().unwrap().is_some()), "the parent starts its child");
  let child = slot.lock().unwrap().clone().expect("the child has started");
  rejecting.await_idle();

  rejecting.set(true);
  parent.tell(message, system.dead_letters());
  let expected: Vec<_> = (0..sends).flat_map(|_| rejected_send(&child)).collect();
  let all_reported = wait_until(|| reports.lock().unwrap().len() >= expected.len());
  rejecting.set(false);

  assert_eq!(*reports.lock().unwrap(), expected, "all reported: {all_reported}");
}

/// `Dispatch.scala:166-170` (`stop`).
#[test]
fn a_rejected_stop_names_its_receiver_after_the_dispatcher() {
  assert_rejected_system_messages(Directive::Restart, "stop child", 1);
}

/// `Dispatch.scala:150-158` (`suspend`, then `resume`): a parent that fails
/// suspends its children, and one that resumes resumes them.
#[test]
fn a_rejected_suspend_and_resume_name_their_receiver_after_the_dispatcher() {
  assert_rejected_system_messages(Directive::Resume, "fail", 2);
}

/// `Dispatch.scala:160-163` (`restart`): a parent that keeps its children
/// across its own restart suspends them and then restarts them.
#[test]
fn a_rejected_suspend_and_restart_name_their_receiver_after_the_dispatcher() {
  assert_rejected_system_messages(Directive::Restart, "fail", 2);
}

// #2483 AC1 & AC5: `context.actor_of` returns `RejectedExecution` to the
// caller, keeps the child registered in its parent, and reports only the
// dispatcher's error without `swallowing exception during message send`.
#[test]
fn issue2483_context_actor_of_returns_rejection_and_keeps_child_registered() {
  type SpawnOutcome = Arc<Mutex<Option<(Result<ActorRef, ActorCreationError>, bool)>>>;

  struct Spawner {
    outcome: SpawnOutcome,
  }

  impl Actor for Spawner {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      let received = Arc::new(AtomicUsize::new(0));
      let props =
        Props::new(move || Counting { received: Arc::clone(&received) }).with_dispatcher(REJECTING_DISPATCHER);
      let result = context.actor_of(props, "child");
      let registered = context.child("child").is_some();
      *self.outcome.lock().unwrap() = Some((result, registered));
      Ok(())
    }
  }

  let rejecting = Rejecting::default();
  rejecting.set(true);
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5))
    .with_executor(REJECTING_DISPATCHER, Arc::new(rejecting.clone()), Throughput::new(5));
  let mut system = pooled_system(dispatchers, Directive::Restart);
  let reports = record_reports(&mut system);
  let outcome = Arc::new(Mutex::new(None));
  let parent = system.actor_of(Props::new({
    let outcome = Arc::clone(&outcome);
    move || Spawner { outcome: Arc::clone(&outcome) }
  }));

  parent.tell("spawn", system.dead_letters());
  assert!(wait_until(|| outcome.lock().unwrap().is_some()), "parent must complete spawn attempt");
  rejecting.set(false);

  let (result, registered) = outcome.lock().unwrap().take().unwrap();
  assert!(
    matches!(result, Err(ActorCreationError::RejectedExecution(_))),
    "expected RejectedExecution, got: {result:?}"
  );
  assert!(registered, "child must remain registered in its parent after rejected start");
  let recorded = reports.lock().unwrap().clone();
  assert_eq!(recorded, [(String::from(DISPATCHER), String::from(REJECTED_TWICE))]);
}

// #2483 AC2: when the parent does not handle the rejection from
// `context.actor_of`, the parent fails and its supervisor decides on it.
#[test]
fn issue2483_unhandled_context_actor_of_rejection_fails_parent_to_supervisor() {
  struct UnhandledParent {
    restarts: Arc<AtomicUsize>,
  }

  impl Actor for UnhandledParent {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      let received = Arc::new(AtomicUsize::new(0));
      let props =
        Props::new(move || Counting { received: Arc::clone(&received) }).with_dispatcher(REJECTING_DISPATCHER);
      context.actor_of(props, "child")?;
      Ok(())
    }

    fn pre_restart(
      &mut self,
      _context: &mut ActorContext<'_>,
      _reason: &FailureCause,
      _message: Option<&Message>,
    ) -> Result<(), ActorError> {
      // Override default `pre_restart` so we do not wait for the child on the
      // still-rejecting dispatcher to terminate before `post_restart`.
      Ok(())
    }

    fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.restarts.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }
  }

  let rejecting = Rejecting::default();
  rejecting.set(true);
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5))
    .with_executor(REJECTING_DISPATCHER, Arc::new(rejecting.clone()), Throughput::new(5));
  let mut system = pooled_system(dispatchers, Directive::Restart);
  let restarts = Arc::new(AtomicUsize::new(0));
  let parent = system.actor_of(Props::new({
    let restarts = Arc::clone(&restarts);
    move || UnhandledParent { restarts: Arc::clone(&restarts) }
  }));

  parent.tell("spawn", system.dead_letters());
  assert!(wait_until(|| restarts.load(Ordering::SeqCst) == 1), "supervisor must restart parent on unhandled rejection");
  rejecting.set(false);
}

// #2483 AC3: a router (pool or group) started with `context.actor_of` on a
// rejecting executor returns `ConfigurationError` with
// `RejectedExecutionError` as its cause, and the name is free again.
#[test]
fn issue2483_router_context_actor_of_returns_configuration_error_with_rejection_cause_and_frees_name() {
  type RouterSpawnOutcome = Arc<Mutex<Option<(Result<ActorRef, ActorCreationError>, bool, bool)>>>;

  struct RouterSpawner {
    kind: &'static str,
    outcome: RouterSpawnOutcome,
  }

  impl Actor for RouterSpawner {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      let received = Arc::new(AtomicUsize::new(0));
      let router_props = if self.kind == "pool" {
        Props::new(move || Counting { received: Arc::clone(&received) })
          .with_router(RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(REJECTING_DISPATCHER))
      } else {
        Props::empty().with_group_router(
          GroupRouterConfig::new(GroupKind::RoundRobin, vec!["/user/target".to_string()])
            .with_router_dispatcher(REJECTING_DISPATCHER),
        )
      };
      let result = context.actor_of(router_props, "router");
      let name_free = context.child("router").is_none();
      let retry_ok =
        context.actor_of(Props::new(|| Counting { received: Arc::new(AtomicUsize::new(0)) }), "router").is_ok();
      *self.outcome.lock().unwrap() = Some((result, name_free, retry_ok));
      Ok(())
    }
  }

  for kind in ["pool", "group"] {
    let rejecting = Rejecting::default();
    rejecting.set(true);
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5))
      .with_executor(REJECTING_DISPATCHER, Arc::new(rejecting.clone()), Throughput::new(5));
    let mut system = pooled_system(dispatchers, Directive::Restart);
    let outcome = Arc::new(Mutex::new(None));
    let parent = system.actor_of(Props::new({
      let outcome = Arc::clone(&outcome);
      move || RouterSpawner { kind, outcome: Arc::clone(&outcome) }
    }));

    parent.tell("spawn", system.dead_letters());
    assert!(wait_until(|| outcome.lock().unwrap().is_some()), "{kind}: parent must finish spawn attempt");
    rejecting.set(false);

    let (result, name_free, retry_ok) = outcome.lock().unwrap().take().unwrap();
    let Err(ActorCreationError::Configuration(config_err)) = result else {
      panic!("{kind}: expected ConfigurationError, got: {result:?}");
    };
    let has_rejection_cause =
      config_err.with_cause_ref::<RejectedExecutionError, _>(|_| ()).expect("cause lock free").is_some();
    assert!(has_rejection_cause, "{kind}: ConfigurationError must carry RejectedExecutionError as cause");
    assert!(name_free, "{kind}: router name must be free after rejected start");
    assert!(retry_ok, "{kind}: retrying with the freed router name must succeed");
  }
}

// #2483 AC3: a pool router whose router dispatcher accepts while its routee
// dispatcher rejects (both fixed-size and resizable initial resize, Pekko
// `Resizer.scala:294-299,312-319`) rolls back cleanly, returns
// `ConfigurationError` with `RejectedExecutionError` as cause, and
// frees the router name.
#[test]
fn issue2483_pool_router_with_accepting_head_and_rejecting_routee_returns_configuration_error_and_frees_name() {
  type PoolOutcome = Arc<Mutex<Option<(Result<ActorRef, ActorCreationError>, bool, bool)>>>;

  struct PoolSpawner {
    resizable: bool,
    outcome: PoolOutcome,
  }

  impl Actor for PoolSpawner {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      let received = Arc::new(AtomicUsize::new(0));
      let config = if self.resizable {
        RouterConfig::new(PoolKind::RoundRobin, 0)
          .with_router_dispatcher(DEFAULT_DISPATCHER_ID)
          .with_resizer(DefaultResizer::defaults())
      } else {
        RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(DEFAULT_DISPATCHER_ID)
      };
      let router_props = Props::new(move || Counting { received: Arc::clone(&received) })
        .with_dispatcher(REJECTING_DISPATCHER)
        .with_router(config);
      let result = context.actor_of(router_props, "router");
      let name_free = context.child("router").is_none();
      let retry_ok =
        context.actor_of(Props::new(|| Counting { received: Arc::new(AtomicUsize::new(0)) }), "router").is_ok();
      *self.outcome.lock().unwrap() = Some((result, name_free, retry_ok));
      Ok(())
    }
  }

  for resizable in [false, true] {
    let label = if resizable { "resizable" } else { "fixed" };
    let rejecting = Rejecting::default();
    rejecting.set(true);
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5))
      .with_executor(REJECTING_DISPATCHER, Arc::new(rejecting.clone()), Throughput::new(5));
    let mut system = pooled_system(dispatchers, Directive::Restart);
    let outcome = Arc::new(Mutex::new(None));
    let parent = system.actor_of(Props::new({
      let outcome = Arc::clone(&outcome);
      move || PoolSpawner { resizable, outcome: Arc::clone(&outcome) }
    }));

    parent.tell("spawn", system.dead_letters());
    assert!(wait_until(|| outcome.lock().unwrap().is_some()), "{label}: parent must finish spawn attempt");
    rejecting.set(false);

    let (result, name_free, retry_ok) = outcome.lock().unwrap().take().unwrap();
    let Err(ActorCreationError::Configuration(config_err)) = result else {
      panic!("{label}: expected ConfigurationError, got: {result:?}");
    };
    let has_rejection_cause =
      config_err.with_cause_ref::<RejectedExecutionError, _>(|_| ()).expect("cause lock free").is_some();
    assert!(has_rejection_cause, "{label}: ConfigurationError must carry RejectedExecutionError as cause");
    assert!(name_free, "{label}: router name must be free after rejected routee start");
    assert!(retry_ok, "{label}: retrying with the freed router name must succeed");
  }
}

// #2483 AC4 & AC5: `system.actor_of` returns the `ActorRef`, the guardian
// fails when it starts the actor, and the system terminates.
#[test]
fn issue2483_system_actor_of_returns_ref_fails_guardian_and_terminates_system() {
  let rejecting = Rejecting::default();
  rejecting.set(true);
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5))
    .with_executor(REJECTING_DISPATCHER, Arc::new(rejecting.clone()), Throughput::new(5));
  let mut system = pooled_system(dispatchers, Directive::Restart);
  let reports = record_reports(&mut system);
  let received = Arc::new(AtomicUsize::new(0));
  let actor = system
    .actor_of(Props::new(move || Counting { received: Arc::clone(&received) }).with_dispatcher(REJECTING_DISPATCHER));
  assert!(!actor.path().name().is_empty(), "system.actor_of must return the ActorRef");

  assert!(wait_until(|| system.is_terminated()), "guardian failure from rejected start must terminate the system");
  rejecting.set(false);

  let recorded = reports.lock().unwrap().clone();
  assert!(
    recorded.iter().any(|(src, msg)| src == DISPATCHER && msg == REJECTED_TWICE),
    "expected dispatcher rejection report: {recorded:?}"
  );
  assert!(
    !recorded.iter().any(|(_, msg)| msg == "swallowing exception during message send"),
    "rejected start must not log swallowing exception during message send: {recorded:?}"
  );
}

// #2483 AC6: a parent suspended N times that starts a child on a rejecting
// executor produces 2N + 1 errors (2 per Suspend + 1 for the rejected start).
#[test]
fn issue2483_suspended_parent_starting_child_on_rejecting_executor_reports_2n_plus_1_errors() {
  struct SuspendedSpawner {
    reports: Arc<Mutex<Vec<(String, String)>>>,
    count_after_spawn: Arc<Mutex<Option<usize>>>,
  }

  impl Actor for SuspendedSpawner {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Err(ActorError::message("trigger restart so pre_restart runs while suspended"))
    }

    fn pre_restart(
      &mut self,
      context: &mut ActorContext<'_>,
      _reason: &FailureCause,
      _message: Option<&Message>,
    ) -> Result<(), ActorError> {
      // During `pre_restart`, the parent's mailbox is suspended once (N = 1).
      let received = Arc::new(AtomicUsize::new(0));
      let props =
        Props::new(move || Counting { received: Arc::clone(&received) }).with_dispatcher(REJECTING_DISPATCHER);
      let result = context.actor_of(props, "child-while-suspended");
      assert!(matches!(result, Err(ActorCreationError::RejectedExecution(_))));
      // Count immediately after `actor_of` returns, before `finish_recreate`
      // sends `Recreate` to the surviving child.
      let count = self
        .reports
        .lock()
        .unwrap()
        .iter()
        .filter(|(src, msg)| src == DISPATCHER || msg == "swallowing exception during message send")
        .count();
      *self.count_after_spawn.lock().unwrap() = Some(count);
      Ok(())
    }
  }

  let rejecting = Rejecting::default();
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5))
    .with_executor(REJECTING_DISPATCHER, Arc::new(rejecting.clone()), Throughput::new(5));
  let mut system = pooled_system(dispatchers, Directive::Restart);
  let reports = record_reports(&mut system);
  let count_after_spawn = Arc::new(Mutex::new(None));
  let parent = system.actor_of(Props::new({
    let reports = Arc::clone(&reports);
    let count_after_spawn = Arc::clone(&count_after_spawn);
    move || SuspendedSpawner { reports: Arc::clone(&reports), count_after_spawn: Arc::clone(&count_after_spawn) }
  }));

  rejecting.set(true);
  parent.tell("fail", system.dead_letters());
  assert!(wait_until(|| count_after_spawn.lock().unwrap().is_some()), "pre_restart must attempt child start");
  rejecting.set(false);
  assert_eq!(count_after_spawn.lock().unwrap().unwrap(), 3, "N=1 suspended parent must produce 2N + 1 = 3 errors");
}

// #2652: an attached pool router (via `system.actor_of` or
// `WeakActorSystem::try_spawn_child`) whose head dispatcher rejects must NOT
// route held or later messages to its routees (`RepointableActorRef.scala:129-131,
// 224-250`).
#[test]
fn issue2652_attached_pool_router_with_rejected_head_does_not_route_held_or_later_messages() {
  let rejecting = Rejecting::default();
  rejecting.set(true);
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5))
    .with_executor(REJECTING_DISPATCHER, Arc::new(rejecting.clone()), Throughput::new(5));
  let mut system = pooled_system(dispatchers, Directive::Restart);

  // Spawn a parent actor that survives child start failure via Restart.
  let parent_restarts = Arc::new(AtomicUsize::new(0));
  struct SurvivingParent {
    restarts: Arc<AtomicUsize>,
  }
  impl Actor for SurvivingParent {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
    fn pre_restart(
      &mut self,
      _context: &mut ActorContext<'_>,
      _reason: &FailureCause,
      _message: Option<&Message>,
    ) -> Result<(), ActorError> {
      Ok(())
    }
    fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.restarts.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }
  }
  let parent = system.actor_of(Props::new({
    let restarts = Arc::clone(&parent_restarts);
    move || SurvivingParent { restarts: Arc::clone(&restarts) }
  }));
  // Ensure parent is started before attaching a child under it.
  parent.tell("warmup", system.dead_letters());
  let weak = system.downgrade();

  let routee_received = Arc::new(AtomicUsize::new(0));
  let router_props = Props::new({
    let received = Arc::clone(&routee_received);
    move || Counting { received: Arc::clone(&received) }
  })
  .with_dispatcher(DEFAULT_DISPATCHER_ID)
  .with_router(RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(REJECTING_DISPATCHER));

  let router = weak
    .try_spawn_child(&parent, router_props, Some("attached-pool"), SupervisorStrategy::default_strategy())
    .expect("attach returns ref");
  // Send a message before / during parent's Supervise pointing of the pool.
  router.tell("held-before-start", system.dead_letters());
  assert!(
    wait_until(|| parent_restarts.load(Ordering::SeqCst) >= 1),
    "parent must fail and restart when attached pool head is rejected"
  );
  // Send another message after the refused start while parent goes on.
  router.tell("sent-after-refusal", system.dead_letters());
  thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
  rejecting.set(false);

  assert_eq!(
    routee_received.load(Ordering::SeqCst),
    0,
    "no held or later message may reach a routee of an attached router whose head was rejected"
  );
}

// #2651: when a pool router started via `context.actor_of` has its head
// rejected while its routees run on another dispatcher:
// 1. `RoutedActorCell.start` has already started the routees before
//    `super.start()` throws (`RoutedActorCell.scala:114-130`), and nothing
//    stops them, so they keep running without a registered parent.
// 2. `RepointableActorRef.initialize` sent `Supervise` to the parent before
//    `point` (`RepointableActorRef.scala:100-101`); because the router name
//    was freed, the parent publishes `Error` `"received Supervise from
//    unregistered child ..., this will not end well"`
//    (`ActorCell.scala:712-727`).
#[test]
fn issue2651_refused_pool_router_keeps_routees_running_and_parent_publishes_unregistered_child_error() {
  struct RouteeProbe {
    started: Arc<AtomicUsize>,
    stopped: Arc<AtomicUsize>,
    self_refs: Arc<Mutex<Vec<ActorRef>>>,
    received: Arc<AtomicUsize>,
  }
  impl Actor for RouteeProbe {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.started.fetch_add(1, Ordering::SeqCst);
      self.self_refs.lock().unwrap().push(context.self_ref());
      Ok(())
    }
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      self.received.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }
    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.stopped.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }
  }

  struct PoolParent {
    started: Arc<AtomicUsize>,
    stopped: Arc<AtomicUsize>,
    self_refs: Arc<Mutex<Vec<ActorRef>>>,
    received: Arc<AtomicUsize>,
    done: Arc<AtomicBool>,
  }
  impl Actor for PoolParent {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      let (started, stopped, self_refs, received) =
        (Arc::clone(&self.started), Arc::clone(&self.stopped), Arc::clone(&self.self_refs), Arc::clone(&self.received));
      let router_props = Props::new(move || RouteeProbe {
        started: Arc::clone(&started),
        stopped: Arc::clone(&stopped),
        self_refs: Arc::clone(&self_refs),
        received: Arc::clone(&received),
      })
      .with_dispatcher(DEFAULT_DISPATCHER_ID)
      .with_router(RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(REJECTING_DISPATCHER));
      let result = context.actor_of(router_props, "refused-pool");
      assert!(matches!(result, Err(ActorCreationError::Configuration(_))));
      assert!(context.child("refused-pool").is_none());
      self.done.store(true, Ordering::SeqCst);
      Ok(())
    }
  }

  let rejecting = Rejecting::default();
  rejecting.set(true);
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5))
    .with_executor(REJECTING_DISPATCHER, Arc::new(rejecting.clone()), Throughput::new(5));
  let mut system = pooled_system(dispatchers, Directive::Restart);

  let all_errors: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
  let err_sink = Arc::clone(&all_errors);
  let subscriber = system.function_ref("issue2651-error-sub", move |_, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      err_sink.lock().unwrap().push((error.log_source().to_owned(), error.message().unwrap_or_default().to_owned()));
    }
  });
  subscribe(&system.event_stream(), &subscriber);

  let started = Arc::new(AtomicUsize::new(0));
  let stopped = Arc::new(AtomicUsize::new(0));
  let self_refs = Arc::new(Mutex::new(Vec::new()));
  let received = Arc::new(AtomicUsize::new(0));
  let done = Arc::new(AtomicBool::new(false));
  let parent = system.actor_of(Props::new({
    let (started, stopped, self_refs, received, done) =
      (Arc::clone(&started), Arc::clone(&stopped), Arc::clone(&self_refs), Arc::clone(&received), Arc::clone(&done));
    move || PoolParent {
      started: Arc::clone(&started),
      stopped: Arc::clone(&stopped),
      self_refs: Arc::clone(&self_refs),
      received: Arc::clone(&received),
      done: Arc::clone(&done),
    }
  }));

  parent.tell("spawn", system.dead_letters());
  assert!(wait_until(|| done.load(Ordering::SeqCst)), "parent must finish spawn attempt");
  let expected_prefix = "received Supervise from unregistered child ";
  let expected_suffix = ", this will not end well";
  let parent_source = parent.path().to_string();
  assert!(
    wait_until(|| {
      all_errors
        .lock()
        .unwrap()
        .iter()
        .any(|(src, msg)| src == &parent_source && msg.starts_with(expected_prefix) && msg.ends_with(expected_suffix))
    }),
    "parent must publish Error for unregistered child Supervise: {:?}",
    all_errors.lock().unwrap()
  );
  assert!(wait_until(|| started.load(Ordering::SeqCst) == 1), "routee must have started before super.start() failed");
  let routee = self_refs.lock().unwrap().first().cloned().expect("routee ref");
  routee.tell("ping", system.dead_letters());
  assert!(wait_until(|| received.load(Ordering::SeqCst) == 1), "routee must keep running without a registered parent");
  assert_eq!(stopped.load(Ordering::SeqCst), 0, "nothing stops the routee of a refused router");
  rejecting.set(false);
}

// `initChild` looks only for the name (`dungeon/Children.scala:169-179`), so a
// parent that has used the name again before it handles `Supervise` reports
// nothing (#2651).
#[test]
fn issue2651_a_parent_that_reuses_the_name_of_a_refused_router_reports_no_unregistered_child() {
  struct ReusingParent {
    turns: Arc<AtomicUsize>,
  }
  impl Actor for ReusingParent {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      if self.turns.fetch_add(1, Ordering::SeqCst) == 0 {
        let pool = RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(REJECTING_DISPATCHER);
        let received = Arc::new(AtomicUsize::new(0));
        let routee = Props::new(move || Counting { received: Arc::clone(&received) });
        let props = routee.clone().with_dispatcher(DEFAULT_DISPATCHER_ID).with_router(pool);
        assert!(matches!(context.actor_of(props, "reused"), Err(ActorCreationError::Configuration(_))));
        context.actor_of(routee, "reused").expect("the name is free again");
      }
      Ok(())
    }
  }

  let rejecting = Rejecting::default();
  rejecting.set(true);
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5))
    .with_executor(REJECTING_DISPATCHER, Arc::new(rejecting.clone()), Throughput::new(5));
  let mut system = pooled_system(dispatchers, Directive::Restart);
  let reported = Arc::new(AtomicBool::new(false));
  let sink = Arc::clone(&reported);
  let subscriber = system.function_ref("issue2651-reuse-sub", move |_, message: Message| {
    let is_report = |error: &Error| error.message().is_some_and(|text| text.starts_with("received Supervise from"));
    if message.downcast_ref::<Error>().is_some_and(is_report) {
      sink.store(true, Ordering::SeqCst);
    }
  });
  subscribe(&system.event_stream(), &subscriber);

  let turns = Arc::new(AtomicUsize::new(0));
  let parent = system.actor_of(Props::new({
    let turns = Arc::clone(&turns);
    move || ReusingParent { turns: Arc::clone(&turns) }
  }));
  parent.tell("spawn", system.dead_letters());
  assert!(wait_until(|| turns.load(Ordering::SeqCst) == 1));
  // The system message of the first turn goes ahead of this message.
  parent.tell("after", system.dead_letters());
  assert!(wait_until(|| turns.load(Ordering::SeqCst) == 2));
  thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
  assert!(!reported.load(Ordering::SeqCst), "a name in use counts as registered");
  rejecting.set(false);
}

// The routees of a refused attached pool outlive the parent of the pool, with
// their own children, and their end tells a head that never starts. Nothing of it
// holds up the end of the system, and nothing is left behind (#2651).
#[test]
fn issue2651_a_refused_attached_pool_outlives_its_parent_and_does_not_hold_up_the_end_of_the_system() {
  struct Nesting {
    routees: Arc<Mutex<Vec<ActorRef>>>,
    nested: Arc<AtomicUsize>,
  }
  impl Actor for Nesting {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.routees.lock().unwrap().push(context.self_ref());
      Ok(())
    }
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      let received = Arc::new(AtomicUsize::new(0));
      context.actor_of_anonymous(Props::new(move || Counting { received: Arc::clone(&received) }));
      self.nested.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }
  }

  let rejecting = Rejecting::default();
  rejecting.set(true);
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5))
    .with_executor(REJECTING_DISPATCHER, Arc::new(rejecting.clone()), Throughput::new(5));
  let mut system = pooled_system(dispatchers, Directive::Stop);
  let received = Arc::new(AtomicUsize::new(0));
  let parent = system.actor_of(Props::new(move || Counting { received: Arc::clone(&received) }));
  parent.tell("warmup", system.dead_letters());

  let routees = Arc::new(Mutex::new(Vec::new()));
  let nested = Arc::new(AtomicUsize::new(0));
  let props = Props::new({
    let (routees, nested) = (Arc::clone(&routees), Arc::clone(&nested));
    move || Nesting { routees: Arc::clone(&routees), nested: Arc::clone(&nested) }
  })
  .with_dispatcher(DEFAULT_DISPATCHER_ID)
  .with_router(RouterConfig::new(PoolKind::RoundRobin, 2).with_router_dispatcher(REJECTING_DISPATCHER));
  let router = system
    .downgrade()
    .try_spawn_child(&parent, props, Some("pool"), SupervisorStrategy::default_strategy())
    .expect("attach returns ref");
  let payload = Arc::new(());
  router.tell(Arc::clone(&payload), system.dead_letters());

  assert!(wait_until(|| system.is_actor_terminated(&parent)), "the parent stops and waits for no unstarted child");
  assert!(wait_until(|| routees.lock().unwrap().len() == 2), "the routees have started");
  let started = routees.lock().unwrap().clone();
  for routee in &started {
    routee.tell("nest", system.dead_letters());
  }
  assert!(wait_until(|| nested.load(Ordering::SeqCst) == 2), "the routees go on");
  system.stop(&started[0]);
  assert!(wait_until(|| system.is_actor_terminated(&started[0])));
  assert!(!system.is_actor_terminated(&router), "the head stays unstarted");
  assert_eq!(Arc::strong_count(&payload), 2, "the head keeps what it was sent");

  drop(system.terminate());
  assert!(wait_until(|| system.is_terminated()), "nothing waits for the refused pool");
  routees.lock().unwrap().clear();
  drop((started, router, parent, system));
  assert!(wait_until(|| Arc::strong_count(&payload) == 1), "the refused pool is released with the system");
  rejecting.set(false);
}
