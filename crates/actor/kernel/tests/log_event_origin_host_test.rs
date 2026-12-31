// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Where a log line gets its time and its thread from, by what the execution
//! host can tell (#3878).
//!
//! In Pekko v2.0.0 an event keeps `System.currentTimeMillis` and
//! `Thread.currentThread` (`event/Logging.scala:742-747`), and the loggers and
//! the uncaught exception handler print both (`event/Logging.scala:1005-1117`,
//! `actor/ActorSystem.scala:875-880`). A `no_std` host may have neither, so the
//! line then carries the time of the host's monotonic clock and the execution
//! context.

use std::any::{type_name_of_val, Any, TypeId};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::FatalErrorSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::std_out::{StandardOutLogger, StdOutLogger};
use fraktor_actor_kernel::kernel::actor::logging::{Debug, Error, EventSink, Info, LogEvent, LogLevel, Warning};
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Message, MessageEnvelope};
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_actor_port::{
  define_execution_host, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, ExecutionHost, PanicPayload,
  RejectedExecution, Runnable, WakeSignal, WakeSignalFactory,
};

/// What the host tells the calling thread about time and threads.
#[derive(Clone, Default)]
struct View {
  wall_clock: Option<i64>,
  utc_offset: Option<i32>,
  thread: Option<&'static str>,
  monotonic: Option<Duration>,
  context: Option<usize>,
}

thread_local! {
  static VIEW: RefCell<View> = RefCell::default();
  static PRINTED: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

fn view<R>(read: impl FnOnce(&View) -> R) -> R {
  VIEW.with(|view| read(&view.borrow()))
}

fn set_view(view: View) {
  VIEW.set(view);
}

struct ScriptedHost(AtomicU64);

impl ExecutionHost for ScriptedHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    view(|view| view.context)
  }

  fn wait_time(&self) -> Option<Duration> {
    view(|view| view.monotonic)
  }

  fn write_standard_out(&self, line: &str) {
    PRINTED.with_borrow_mut(|printed| printed.push(line.to_owned()));
  }

  fn random_u64(&self) -> u64 {
    self.0.fetch_add(1, Ordering::Relaxed)
  }

  fn wall_clock_millis(&self) -> Option<i64> {
    view(|view| view.wall_clock)
  }

  fn current_thread_name(&self) -> Option<String> {
    view(|view| view.thread.map(str::to_owned))
  }

  fn utc_offset_seconds(&self, _epoch_millis: i64) -> Option<i32> {
    view(|view| view.utc_offset)
  }
}

static HOST: ScriptedHost = ScriptedHost(AtomicU64::new(0));

define_execution_host!(HOST);

/// A `no_std` host with a monotonic clock and context ids, as Embassy's is.
fn embedded(context: usize) -> View {
  View { monotonic: Some(Duration::from_micros(12_345_678)), context: Some(context), ..View::default() }
}

/// Prints `event` with the logger of the kernel, and returns the line.
fn printed(event: &dyn LogEvent) -> String {
  printed_by(&StandardOutLogger, event)
}

fn printed_by(logger: &dyn StdOutLogger, event: &dyn LogEvent) -> String {
  logger.print(event);
  PRINTED.with_borrow_mut(|printed| printed.pop()).expect("the logger printed a line")
}

fn info() -> Info {
  Info::new(String::from("src"), 0, "hello")
}

#[test]
fn a_line_of_a_host_without_wall_clock_and_thread_name_has_the_uptime_and_the_context() {
  set_view(embedded(7));
  let source = || String::from("src");
  assert_eq!(printed(&Error::new(source(), 0, "hello")), "[ERROR] [+12.345] [ctx-7] [src] hello");
  assert_eq!(printed(&Warning::new(source(), 0, "hello")), "[WARN] [+12.345] [ctx-7] [src] hello");
  assert_eq!(printed(&Info::new(source(), 0, "hello")), "[INFO] [+12.345] [ctx-7] [src] hello");
  assert_eq!(printed(&Debug::new(source(), 0, "hello")), "[DEBUG] [+12.345] [ctx-7] [src] hello");
}

#[test]
fn an_event_keeps_the_uptime_and_the_context_of_its_creation() {
  set_view(embedded(7));
  let event = info();
  set_view(View { monotonic: Some(Duration::from_secs(99)), context: Some(8), ..View::default() });
  assert_eq!(printed(&event), "[INFO] [+12.345] [ctx-7] [src] hello");
}

#[test]
fn uptimes_have_three_digits_of_milliseconds() {
  let uptimes = [
    (Duration::ZERO, "+0.000"),
    (Duration::from_nanos(999_999), "+0.000"),
    (Duration::from_millis(1), "+0.001"),
    (Duration::from_millis(60_050), "+60.050"),
    (Duration::MAX, "+18446744073709551615.999"),
  ];
  for (uptime, text) in uptimes {
    set_view(View { monotonic: Some(uptime), ..embedded(7) });
    assert_eq!(printed(&info()), format!("[INFO] [{text}] [ctx-7] [src] hello"));
  }
}

/// The line of Pekko's `InfoFormat` with `Helpers.timestamp`
/// (`util/Helpers.scala:113-115`): a host with a wall clock and thread names
/// prints nothing of its monotonic clock and its contexts.
#[test]
fn a_line_of_a_host_with_wall_clock_and_thread_name_is_that_of_pekko() {
  set_view(View {
    wall_clock: Some(1_000),
    utc_offset: Some(9 * 3_600),
    thread: Some("sys-default-dispatcher-1"),
    ..embedded(7)
  });
  let event = info();
  assert_eq!(event.timestamp(), Some(1_000));
  assert_eq!(event.thread_name(), Some("sys-default-dispatcher-1"));
  assert_eq!(printed(&event), "[INFO] [01/01/1970 09:00:01.000] [sys-default-dispatcher-1] [src] hello");
}

/// An uptime is no time since the Unix epoch and a context is no thread, so
/// the accessors that mirror Pekko's fields do not answer with them.
#[test]
fn the_fallbacks_are_not_the_time_and_the_thread_of_pekko() {
  set_view(embedded(7));
  let event = info();
  assert_eq!(event.timestamp(), None);
  assert_eq!(event.thread_name(), None);
}

/// Prints an event as the kernel did before #3878, with nothing for what the
/// host has no Pekko value for.
struct NoFallback;

impl StdOutLogger for NoFallback {
  fn println(&self, line: &str) {
    HOST.write_standard_out(line);
  }

  fn info(&self, event: &dyn LogEvent) {
    let time = event.timestamp().map_or_else(String::new, |_| self.timestamp(event));
    let thread = event.thread_name().unwrap_or_default();
    self.println(&format!("[INFO] [{time}] [{thread}] [src] hello"));
  }
}

/// Compares the line of `logger` with the model for every host that these
/// values make, and returns how many hosts there are and how many lines differ.
///
/// Each value stands next to the text that the model expects of it. A wall
/// clock and a thread name decide alone, whatever the clock and the context
/// that stand in for them say. `usize::MAX` names no context
/// (`ExecutionHost::context_id`).
fn differing_lines(logger: &dyn StdOutLogger) -> (usize, usize) {
  let wall_clocks = [
    (None, None),
    (Some(-1), Some("12/31/1969 23:59:59.999")),
    (Some(0), Some("01/01/1970 00:00:00.000")),
    (Some(1_000), Some("01/01/1970 00:00:01.000")),
  ];
  let monotonics = [(None, ""), (Some(Duration::ZERO), "+0.000"), (Some(Duration::from_micros(12_345_678)), "+12.345")];
  let threads = [None, Some(""), Some("main")];
  let contexts = [(None, ""), (Some(0), "ctx-0"), (Some(7), "ctx-7"), (Some(usize::MAX), "")];
  let (mut hosts, mut differing) = (0, 0);
  for (wall_clock, time) in wall_clocks {
    for (monotonic, uptime) in monotonics {
      for thread in threads {
        for (context, tag) in contexts {
          set_view(View { wall_clock, monotonic, thread, context, ..View::default() });
          let event = info();
          assert_eq!((event.timestamp(), event.thread_name()), (wall_clock, thread), "the values of Pekko");
          let expected = format!("[INFO] [{}] [{}] [src] hello", time.unwrap_or(uptime), thread.unwrap_or(tag));
          hosts += 1;
          differing += usize::from(printed_by(logger, &event) != expected);
        }
      }
    }
  }
  (hosts, differing)
}

#[test]
fn the_line_of_every_host_is_that_of_the_model() {
  assert_eq!(differing_lines(&StandardOutLogger), (144, 0));
}

/// The negative control. Of the 36 hosts at each of 3 wall clocks, only those
/// without a thread name and with a context differ: 3 * 3 * 2 = 18. Without a
/// wall clock, all differ but those that have no monotonic clock and have a
/// thread name or no context: 36 - (2 * 4 + 2) = 26.
#[test]
fn a_logger_without_the_fallbacks_differs_from_the_model() {
  assert_eq!(differing_lines(&NoFallback), (144, 18 + 26));
}

struct Catcher;

impl FailureCatcher for Catcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    match catch_unwind(AssertUnwindSafe(body)) {
      | Ok(()) => RunOutcome::Completed,
      | Err(payload) => RunOutcome::Failed {
        message: payload.downcast_ref::<&str>().map(|text| String::from(*text)),
        cause_type: type_name_of_val(&*payload),
        payload: Some(payload),
      },
    }
  }
}

struct CatchingBoundary;

impl ShardBoundary for CatchingBoundary {
  fn close(&self) {}

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    Some(Arc::new(Catcher))
  }

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

/// Keeps the line of each uncaught error that the system logs.
#[derive(Default)]
struct UncaughtErrors(Mutex<Vec<String>>);

impl EventSink for UncaughtErrors {
  fn publish(&self, event: &dyn LogEvent) {
    let uncaught = event.message().is_some_and(|text| text.starts_with("Uncaught error from thread"));
    if event.level() == LogLevel::Error && uncaught {
      self.0.lock().unwrap().push(printed(event));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

fn logged_system(name: &str, setup: ActorSystemSetup) -> (ActorSystem, Arc<UncaughtErrors>) {
  let setup = setup.with_setup(FatalErrorSettings::new(false));
  let system = ActorSystem::with_setup(name, Arc::new(CatchingBoundary), setup);
  let uncaught = Arc::new(UncaughtErrors::default());
  system.set_event_sink(Arc::clone(&uncaught) as Arc<dyn EventSink>);
  (system, uncaught)
}

/// The start of the one line of `uncaught`, up to the cause.
fn uncaught_line(uncaught: &UncaughtErrors) -> String {
  let lines = uncaught.0.lock().unwrap();
  let [line] = lines.as_slice() else { panic!("one uncaught error, not {lines:?}") };
  let (line, _cause) = line.rsplit_once(" (").expect("the line has a cause");
  line.to_owned()
}

/// Panics when the receive timeout is looked at, which leaves the run
/// (`ActorCell.scala:568-585`, `Mailbox.scala:262-272`).
struct Timeless;

impl MessageEnvelope for Timeless {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<String>()
  }

  fn receive_timeout_type_id(&self) -> TypeId {
    panic!("no receive timeout type")
  }
}

/// Counts its messages, and has a receive timeout.
struct Counting(Arc<AtomicUsize>);

impl Actor for Counting {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_secs(3_600)));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }
}

fn counting() -> (Props, Arc<AtomicUsize>) {
  let received = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&received);
  (Props::new(move || Counting(Arc::clone(&count))), received)
}

fn tell(actor: &ActorRef, message: impl Any + Send + Sync) {
  actor.tell(message, actor.no_sender());
}

fn uncaught_panic(name: &str) -> String {
  let (mut system, uncaught) = logged_system(name, ActorSystemSetup::empty());
  let (props, received) = counting();
  let actor = system.actor_of(props);
  tell(&actor, Message::from_envelope(Timeless));
  tell(&actor, "after");
  system.run_until_idle();
  assert_eq!(received.load(Ordering::Relaxed), 1, "the actor goes on after the lost envelope");
  uncaught_line(&uncaught)
}

#[test]
fn an_uncaught_panic_names_the_context_where_threads_have_no_name() {
  for id in [0, 11] {
    set_view(embedded(id));
    let source = "org.apache.pekko.actor.ActorSystemImpl(Embedded)";
    let expected = format!("[ERROR] [+12.345] [ctx-{id}] [{source}] Uncaught error from thread [ctx-{id}]");
    assert_eq!(uncaught_panic("Embedded"), expected);
  }
}

#[test]
fn an_uncaught_panic_names_the_thread_as_pekko_does() {
  set_view(View { wall_clock: Some(1_000), thread: Some("main"), ..embedded(12) });
  assert_eq!(
    uncaught_panic("Named"),
    "[ERROR] [01/01/1970 00:00:01.000] [main] [org.apache.pekko.actor.ActorSystemImpl(Named)] Uncaught error from thread \
     [main]"
  );
}

/// Keeps the tasks for the test to run, or refuses them.
#[derive(Clone, Default)]
struct Refusing {
  refuses: Arc<AtomicBool>,
  tasks: Arc<Mutex<VecDeque<Runnable>>>,
}

impl DispatcherExecutor for Refusing {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.refuses.load(Ordering::Relaxed) {
      return Err(RejectedExecution::new(task).into());
    }
    self.tasks.lock().unwrap().push_back(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for Refusing {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

impl Refusing {
  /// Runs the oldest task, and returns whether there was one.
  fn run_one(&self) -> bool {
    let task = self.tasks.lock().unwrap().pop_front();
    task.map(Runnable::run).is_some()
  }
}

/// The system waits for nothing here, so its signals never sleep.
struct NoWait;

impl WakeSignalFactory for NoWait {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(NoWait)
  }
}

impl WakeSignal for NoWait {
  fn notify(&self) {}

  fn wait(&self, _max: Duration) -> bool {
    false
  }
}

/// Rejects the next run of an actor twice, at the end of the run before it
/// (`Mailbox.scala:262-272`), and returns the line that the system logs.
fn uncaught_rejection(name: &str) -> String {
  const REFUSING: &str = "refusing";
  let executor = Refusing::default();
  let dispatchers =
    Dispatchers::with_defaults().with_executor(REFUSING, Arc::new(executor.clone()), Throughput::new(1));
  let setup =
    ActorSystemSetup::empty().with_setup(DispatcherPrerequisites::new(Arc::new(NoWait))).with_setup(dispatchers);
  let (mut system, uncaught) = logged_system(name, setup);
  let (props, received) = counting();
  let actor = system.actor_of(props.with_dispatcher(REFUSING));
  tell(&actor, "first");
  tell(&actor, "second");
  system.run_until_idle();
  executor.refuses.store(true, Ordering::Relaxed);
  while executor.run_one() {}
  assert_eq!(received.load(Ordering::Relaxed), 1, "a run takes one message");
  uncaught_line(&uncaught)
}

#[test]
fn an_uncaught_rejection_names_the_context_where_threads_have_no_name() {
  for id in [13, usize::MAX - 1] {
    set_view(embedded(id));
    let source = "org.apache.pekko.actor.ActorSystemImpl(Refused)";
    let expected = format!("[ERROR] [+12.345] [ctx-{id}] [{source}] Uncaught error from thread [ctx-{id}]");
    assert_eq!(uncaught_rejection("Refused"), expected);
  }
}

#[test]
fn an_uncaught_rejection_names_the_thread_as_pekko_does() {
  set_view(View { wall_clock: Some(1_000), thread: Some("pool-1"), ..embedded(14) });
  assert_eq!(
    uncaught_rejection("RefusedNamed"),
    "[ERROR] [01/01/1970 00:00:01.000] [pool-1] [org.apache.pekko.actor.ActorSystemImpl(RefusedNamed)] Uncaught error \
     from thread [pool-1]"
  );
}
