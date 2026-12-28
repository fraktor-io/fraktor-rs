// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-tests/src/test/scala/org/apache/pekko/actor/CoordinatedShutdownSpec.scala.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::{
  collections::{BTreeMap, BTreeSet},
  error::Error,
  future::{pending, ready, Future},
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex, OnceLock, Weak,
  },
  task::{Poll, Waker},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::ShutdownHooksSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::settings::CoordinatedShutdownConfig;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::settings::CoordinatedShutdownSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::settings::CoordinatedShutdownSettingsError;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::ActorSystemTerminateReason;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::ClusterDowningReason;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdown;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownFuture;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownId;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::Reason;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::ShutdownPhaseConfig;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::UnknownReason;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::Info;
use fraktor_actor_kernel::kernel::actor::logging::LogEvent;
use fraktor_actor_kernel::kernel::actor::logging::Warning;
use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;
use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_kernel::kernel::actor::scheduler::Scheduler;
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::TimeoutError;
use fraktor_actor_port::shutdown_hook::{ShutdownHookError, ShutdownHookId, ShutdownHooks};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_testkit::test_kit::TestProbe;

use std::any::Any;
use std::future;
use std::sync::atomic::AtomicUsize;
use std::thread;
fn phase(depends_on: &[&str]) -> ShutdownPhaseConfig {
  ShutdownPhaseConfig {
    depends_on: depends_on.iter().copied().map(str::to_owned).collect(),
    timeout: Some(Duration::from_secs(10)),
    recover: Some(true),
    enabled: Some(true),
  }
}

// Scala's `Map` keeps the last entry of a repeated key, and so does
// `BTreeMap::insert`.
fn phases_config(definitions: &[(&str, &[&str])]) -> CoordinatedShutdownConfig {
  let mut phases = BTreeMap::new();
  for &(name, depends_on) in definitions {
    phases.insert(name.to_owned(), phase(depends_on));
  }
  CoordinatedShutdownConfig { phases, ..CoordinatedShutdownConfig::default() }
}

fn default_settings() -> CoordinatedShutdownSettings {
  CoordinatedShutdownSettings::try_from(CoordinatedShutdownConfig::default()).expect("the default settings are valid")
}

fn check_topological_sort(definitions: &[(&str, &[&str])]) -> Vec<String> {
  let config = phases_config(definitions);
  let settings = CoordinatedShutdownSettings::try_from(config.clone()).expect("an acyclic phase graph");
  let result = settings.ordered_phases().to_vec();
  for (index, name) in result.iter().enumerate() {
    if let Some(phase) = config.phases.get(name) {
      for dependency in &phase.depends_on {
        let position = result.iter().position(|ordered| ordered == dependency);
        assert!(
          position.is_some_and(|position| position < index),
          "phase [{name}] depends on [{dependency}] but was ordered before it in topological sort result {result:?}"
        );
      }
    }
  }
  result
}

// CoordinatedShutdown must "sort phases in topological order".
#[test]
fn coordinated_shutdown_must_sort_phases_in_topological_order() {
  assert!(check_topological_sort(&[]).is_empty());

  assert_eq!(check_topological_sort(&[("a", &[])]), ["a"]);

  assert_eq!(check_topological_sort(&[("b", &["a"])]), ["a", "b"]);

  let result1 = check_topological_sort(&[("c", &["a"]), ("b", &["a"])]);
  assert_eq!(result1[0], "a");
  // b, c can be in any order
  assert_eq!(result1.iter().map(String::as_str).collect::<BTreeSet<_>>(), BTreeSet::from(["a", "b", "c"]));

  assert_eq!(check_topological_sort(&[("b", &["a"]), ("c", &["b"])]), ["a", "b", "c"]);

  assert_eq!(check_topological_sort(&[("b", &["a"]), ("c", &["a", "b"])]), ["a", "b", "c"]);

  let result2 = check_topological_sort(&[("c", &["a", "b"])]);
  assert_eq!(result2.last().map(String::as_str), Some("c"));
  // a, b can be in any order
  assert_eq!(result2.iter().map(String::as_str).collect::<BTreeSet<_>>(), BTreeSet::from(["a", "b", "c"]));

  assert_eq!(
    check_topological_sort(&[("b", &["a"]), ("c", &["b"]), ("d", &["b", "c"]), ("e", &["d"])]),
    ["a", "b", "c", "d", "e"]
  );

  let result3 = check_topological_sort(&[("a2", &["a1"]), ("a3", &["a2"]), ("b2", &["b1"]), ("b3", &["b2"])]);
  let (a, b): (Vec<_>, Vec<_>) = result3.iter().map(String::as_str).partition(|name| name.starts_with('a'));
  assert_eq!(a, ["a1", "a2", "a3"]);
  assert_eq!(b, ["b1", "b2", "b3"]);
}

// CoordinatedShutdown must "detect cycles in phases (non-DAG)".
#[test]
fn coordinated_shutdown_must_detect_cycles_in_phases() {
  let cyclic: [&[(&str, &[&str])]; 4] = [
    &[("a", &["a"])],
    &[("b", &["a"]), ("a", &["b"])],
    &[("c", &["a"]), ("c", &["b"]), ("b", &["c"])],
    &[("d", &["a"]), ("d", &["c"]), ("c", &["b"]), ("b", &["d"])],
  ];

  for definitions in cyclic {
    let result = CoordinatedShutdownSettings::try_from(phases_config(definitions));
    assert!(
      matches!(result, Err(CoordinatedShutdownSettingsError::PhaseCycle { .. })),
      "a phase graph with a cycle was not rejected as a cycle: {definitions:?} gave {result:?}"
    );
  }
}

// CoordinatedShutdown must "have pre-defined phases from config".
#[test]
fn coordinated_shutdown_must_have_pre_defined_phases_from_config() {
  assert_eq!(
    default_settings().ordered_phases(),
    [
      "before-service-unbind",
      "service-unbind",
      "service-requests-done",
      "service-stop",
      "before-cluster-shutdown",
      "cluster-sharding-shutdown-region",
      "cluster-leave",
      "cluster-exiting",
      "cluster-exiting-done",
      "cluster-shutdown",
      "before-actor-system-terminate",
      "actor-system-terminate",
    ]
  );
}

// CoordinatedShutdown must "parse phases from config".
#[test]
fn coordinated_shutdown_must_parse_phases_from_config() {
  let config = CoordinatedShutdownConfig {
    default_phase_timeout: Duration::from_secs(10),
    phases: BTreeMap::from([
      ("a".to_owned(), ShutdownPhaseConfig::default()),
      (
        "b".to_owned(),
        ShutdownPhaseConfig {
          depends_on: BTreeSet::from(["a".to_owned()]),
          timeout: Some(Duration::from_secs(15)),
          ..ShutdownPhaseConfig::default()
        },
      ),
      (
        "c".to_owned(),
        ShutdownPhaseConfig {
          depends_on: BTreeSet::from(["a".to_owned(), "b".to_owned()]),
          recover: Some(false),
          ..ShutdownPhaseConfig::default()
        },
      ),
    ]),
    ..CoordinatedShutdownConfig::default()
  };

  let settings = CoordinatedShutdownSettings::try_from(config).expect("the phases a, b and c are valid");

  let parsed: BTreeMap<&str, (BTreeSet<&str>, Duration, bool, bool)> = settings
    .phases()
    .iter()
    .map(|(name, phase)| {
      let depends_on = phase.depends_on().iter().map(String::as_str).collect();
      (name.as_str(), (depends_on, phase.timeout(), phase.recover(), phase.enabled()))
    })
    .collect();
  assert_eq!(
    parsed,
    BTreeMap::from([
      ("a", (BTreeSet::new(), Duration::from_secs(10), true, true)),
      ("b", (BTreeSet::from(["a"]), Duration::from_secs(15), true, true)),
      ("c", (BTreeSet::from(["a", "b"]), Duration::from_secs(10), false, true)),
    ])
  );
}

// CoordinatedShutdown must "default exit code to 0".
#[test]
fn coordinated_shutdown_must_default_exit_code_to_0() {
  assert_eq!(default_settings().exit_code(None), 0);
}

// CoordinatedShutdown must "default exit code to -1 when the Reason is
// ClusterDowning".
#[test]
fn coordinated_shutdown_must_default_exit_code_to_minus_1_when_the_reason_is_cluster_downing() {
  assert_eq!(default_settings().exit_code(Some(&ClusterDowningReason)), -1);
}

// CoordinatedShutdown must "not allow terminate-actor-system=off &&
// run-by-actor-system-terminate=on".
#[test]
fn coordinated_shutdown_must_not_allow_terminate_actor_system_off_and_run_by_actor_system_terminate_on() {
  let config = CoordinatedShutdownConfig { terminate_actor_system: false, ..CoordinatedShutdownConfig::default() };

  let result = CoordinatedShutdownSettings::try_from(config);

  assert!(
    matches!(result, Err(CoordinatedShutdownSettingsError::Configuration(_))),
    "terminate-actor-system=off with run-by-actor-system-terminate=on was not rejected as a configuration: {result:?}"
  );
}

// The tasks and the run of the phases, cases 4 to 14. The original builds
// `new CoordinatedShutdown(extSys, phases)`, which is private to Pekko; the
// port creates the system's extension from settings with the same phases.
// The scheduler runs on a manual clock: the original's sleeps, the work of
// its `Future { ... }` bodies and the phase timeouts happen when a test moves
// the clock. The test actor and the probes are a recorded list of messages.

type TaskResult = Result<(), Box<dyn Error + Send + Sync>>;

/// The scheduler and the executor that later work runs on.
type Timers = (Arc<dyn Scheduler>, Arc<dyn TaskExecutor>);

const TICK: Duration = Duration::from_millis(10);

struct ManualClock {
  nanos: AtomicU64,
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire))
  }
}

#[derive(Debug)]
struct CustomReason;

impl Reason for CustomReason {}

/// What the tasks tell the test actor of the original, in order.
#[derive(Clone, Default)]
struct Messages(Arc<Mutex<Vec<String>>>);

impl Messages {
  fn tell(&self, message: &str) {
    self.0.lock().unwrap().push(message.to_owned());
  }

  fn received(&self) -> Vec<String> {
    self.0.lock().unwrap().clone()
  }
}

/// The state of a [`later_on`] future: whether its body has run, and the
/// waker of its task.
#[derive(Default)]
struct Later {
  done: bool,
  waker: Option<Waker>,
}

/// Returns a future that runs `body` once `delay` has passed on the
/// scheduler and then succeeds, as the original's `Future { ... }` runs its
/// body after the task's function has returned.
fn later_on(
  timers: &Timers,
  delay: Duration,
  body: impl FnOnce() + Send + 'static,
) -> impl Future<Output = TaskResult> + Send + 'static {
  let state = Arc::new(Mutex::new(Later::default()));
  let fired = Arc::clone(&state);
  let body = Mutex::new(Some(body));
  let task = Arc::new(FnSchedulerTask::new(move || {
    if let Some(body) = body.lock().unwrap().take() {
      body();
    }
    let waker = {
      let mut later = fired.lock().unwrap();
      later.done = true;
      later.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }));
  let (scheduler, executor) = timers;
  let scheduled = scheduler.schedule_once(delay, task, Arc::clone(executor)).expect("the scheduler is running");
  future::poll_fn(move |context| {
    let _scheduled = &scheduled;
    let mut later = state.lock().unwrap();
    if later.done {
      Poll::Ready(Ok(()))
    } else {
      later.waker = Some(context.waker().clone());
      Poll::Pending
    }
  })
}

/// A task that tells `message` and succeeds at once.
fn tell(messages: &Messages, message: &'static str) -> impl FnOnce() -> future::Ready<TaskResult> + Send + 'static {
  let messages = messages.clone();
  move || {
    messages.tell(message);
    ready(TaskResult::Ok(()))
  }
}

fn timed_phase(depends_on: &[&str], timeout: Duration, recover: bool, enabled: bool) -> ShutdownPhaseConfig {
  ShutdownPhaseConfig {
    depends_on: depends_on.iter().copied().map(str::to_owned).collect(),
    timeout: Some(timeout),
    recover: Some(recover),
    enabled: Some(enabled),
  }
}

/// A system whose coordinated shutdown has the given phases, with its manual
/// clock and the warnings and infos it published.
struct Shutdown {
  system: ActorSystem,
  clock: Arc<ManualClock>,
  co: Arc<CoordinatedShutdown>,
  logs: Arc<Mutex<Vec<String>>>,
}

impl Shutdown {
  fn new(phases: Vec<(&str, ShutdownPhaseConfig)>) -> Self {
    let config = CoordinatedShutdownConfig {
      phases: phases.into_iter().map(|(name, phase)| (name.to_owned(), phase)).collect(),
      ..CoordinatedShutdownConfig::default()
    };
    let settings = CoordinatedShutdownSettings::try_from(config).expect("the phases are valid");
    let setup =
      ActorSystemSetup::empty().with_setup(settings).with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32));
    let clock = Arc::new(ManualClock { nanos: AtomicU64::new(0) });
    let mut system = ActorSystem::with_setup(
      "CoordinatedShutdownSpec",
      Arc::new(ChannelBoundary::new()),
      (setup).with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
    );
    let logs = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&logs);
    let collector = system.function_ref("coordinatedShutdownLogs", move |_: Option<&ActorRef>, message: Message| {
      if let Some(warning) = message.downcast_ref::<Warning>() {
        recorded.lock().unwrap().push(format!("warning: {}", warning.message().expect("the event carries a message")));
      } else if let Some(info) = message.downcast_ref::<Info>() {
        recorded.lock().unwrap().push(format!("info: {}", info.message().expect("the event carries a message")));
      }
    });
    let stream = system.event_stream();
    stream.subscribe(Some(collector.clone()), EventClass::of::<Warning>());
    stream.subscribe(Some(collector), EventClass::of::<Info>());
    system.run_until_idle();
    let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
    Self { system, clock, co, logs }
  }

  fn timers(&self) -> Timers {
    (self.system.scheduler(), self.system.default_task_executor())
  }

  /// Moves the clock one tick at a time, running what the scheduler has due
  /// after each tick, until `done` holds or `limit` has passed. Returns
  /// whether `done` holds.
  fn advance_until(&mut self, limit: Duration, mut done: impl FnMut() -> bool) -> bool {
    let mut passed = Duration::ZERO;
    while !done() {
      if passed >= limit {
        return false;
      }
      passed += TICK;
      self.clock.nanos.fetch_add(u64::try_from(TICK.as_nanos()).unwrap(), Ordering::AcqRel);
      for _ in 0..10_000 {
        match self.system.advance_scheduler_tick() {
          | TickOutcome::Advanced => {},
          | TickOutcome::Sleep(_) | TickOutcome::Stopped => break,
        }
      }
      self.system.run_until_idle();
    }
    true
  }

  /// The published warnings and infos, as `warning: ...` and `info: ...`.
  fn logs(&mut self) -> Vec<String> {
    self.system.run_until_idle();
    self.logs.lock().unwrap().clone()
  }
}

fn empty_phase() -> ShutdownPhaseConfig {
  phase(&[])
}

// CoordinatedShutdown must "run ordered phases".
#[test]
fn coordinated_shutdown_must_run_ordered_phases() {
  let mut shutdown = Shutdown::new(vec![("a", empty_phase()), ("b", phase(&["a"])), ("c", phase(&["b", "a"]))]);
  let co = Arc::clone(&shutdown.co);
  let test_actor = Messages::default();
  co.add_task("a", "a1", tell(&test_actor, "A")).unwrap();
  co.add_task("b", "b1", tell(&test_actor, "B")).unwrap();
  co.add_task("b", "b2", {
    let (timers, test_actor) = (shutdown.timers(), test_actor.clone());
    // to verify that c is not performed before b
    move || later_on(&timers, Duration::from_millis(100), move || test_actor.tell("B"))
  })
  .unwrap();
  co.add_task("c", "c1", tell(&test_actor, "C")).unwrap();

  let result = co.run(UnknownReason);

  assert!(!shutdown.advance_until(Duration::from_millis(50), || result.is_completed()), "phase b waits for b2");
  assert_eq!(test_actor.received(), ["A", "B"]);
  assert!(shutdown.advance_until(Duration::from_secs(1), || result.is_completed()));
  assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
  assert_eq!(test_actor.received(), ["A", "B", "B", "C"]);
}

// CoordinatedShutdown must "cancel shutdown tasks".
#[test]
fn coordinated_shutdown_must_cancel_shutdown_tasks() {
  let mut shutdown = Shutdown::new(vec![("a", empty_phase())]);
  let probe = Messages::default();
  let create_task = |message: &'static str| {
    let probe = probe.clone();
    move || async move {
      probe.tell(message);
      TaskResult::Ok(())
    }
  };

  let task1 = shutdown.co.add_cancellable_task("a", "copy1", create_task("copy1")).unwrap();
  let task2 = shutdown.co.add_cancellable_task("a", "copy2", create_task("copy2")).unwrap();
  let task3 = shutdown.co.add_cancellable_task("a", "copy3", create_task("copy3")).unwrap();

  assert!(!task1.is_cancelled());
  assert!(!task2.is_cancelled());
  assert!(!task3.is_cancelled());

  task2.cancel();
  assert!(task2.is_cancelled());

  let result = shutdown.co.run(UnknownReason);
  shutdown.system.run_until_idle();
  assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
  let messages = probe.received();
  assert_eq!(messages.len(), 2);
  assert_eq!(messages.iter().collect::<BTreeSet<_>>().len(), 2);
  for message in &messages {
    assert!(message == "copy1" || message == "copy3", "Unexpected probe message {message}!");
  }
}

// CoordinatedShutdown must "re-register the same task if requested".
#[test]
fn coordinated_shutdown_must_re_register_the_same_task_if_requested() {
  let mut shutdown = Shutdown::new(vec![("a", empty_phase())]);
  let test_probe = Messages::default();

  let task_name = "labor";
  let task = {
    let test_probe = test_probe.clone();
    move || async move {
      test_probe.tell(task_name);
      TaskResult::Ok(())
    }
  };

  let task1 = shutdown.co.add_cancellable_task("a", task_name, task.clone()).unwrap();
  let task2 = shutdown.co.add_cancellable_task("a", task_name, task.clone()).unwrap();
  let task3 = shutdown.co.add_cancellable_task("a", task_name, task).unwrap();

  for t in [&task1, &task2, &task3] {
    assert!(!t.is_cancelled());
  }

  task1.cancel();
  assert!(task1.is_cancelled());

  let result = shutdown.co.run(UnknownReason);
  shutdown.system.run_until_idle();
  assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
  let messages = test_probe.received();
  assert_eq!(messages.len(), 2);
  assert_eq!(messages.iter().collect::<BTreeSet<_>>().len(), 1);
  assert_eq!(messages[0], task_name);
}

// CoordinatedShutdown must "honor registration and cancellation in later
// phases". The work of each task runs after its function has returned: the
// tasks of phase a one tick later, and those of phase b five ticks later.
#[test]
fn coordinated_shutdown_must_honor_registration_and_cancellation_in_later_phases() {
  let mut shutdown = Shutdown::new(vec![("a", empty_phase()), ("b", phase(&["a"]))]);
  let co: Weak<CoordinatedShutdown> = Arc::downgrade(&shutdown.co);
  let timers = shutdown.timers();
  let test_probe = Messages::default();
  let delay = |phase: &str| if phase == "a" { TICK } else { TICK * 5 };

  // The original's `object TaskAB` reads each other's handle lazily.
  let task_a: Arc<OnceLock<Arc<dyn Cancellable>>> = Arc::new(OnceLock::new());
  let task_b: Arc<OnceLock<Arc<dyn Cancellable>>> = Arc::new(OnceLock::new());
  let cancels = |phase: &'static str, other: &Arc<OnceLock<Arc<dyn Cancellable>>>, message: &'static str| {
    let (other, test_probe, timers) = (Arc::clone(other), test_probe.clone(), timers.clone());
    move || {
      later_on(&timers, delay(phase), move || {
        other.get().expect("the other task is registered").cancel();
        test_probe.tell(message);
      })
    }
  };
  let registered = shutdown.co.add_cancellable_task("a", "taskA", cancels("a", &task_b, "A cancels B")).unwrap();
  assert!(task_a.set(registered).is_ok());
  let registered = shutdown.co.add_cancellable_task("b", "taskB", cancels("b", &task_a, "B cancels A")).unwrap();
  assert!(task_b.set(registered).is_ok());

  let adds = |phase: &'static str, to: &'static str, name: &'static str, message: &'static str| {
    let (co, test_probe, timers) = (co.clone(), test_probe.clone(), timers.clone());
    move || {
      let inner = timers.clone();
      later_on(&timers, delay(phase), move || {
        let co = co.upgrade().expect("the shutdown runs");
        co.add_cancellable_task(to, name, move || later_on(&inner, delay(to), move || test_probe.tell(message)))
          .unwrap();
      })
    }
  };
  shutdown.co.add_cancellable_task("a", "taskA", adds("a", "b", "dependentTaskB", "A adds B")).unwrap();
  shutdown.co.add_cancellable_task("a", "taskA", adds("a", "a", "dependentTaskA", "A adds A")).unwrap();
  shutdown.co.add_cancellable_task("b", "taskB", adds("b", "a", "dependentTaskA", "B adds A")).unwrap();

  for t in [task_a.get().unwrap(), task_b.get().unwrap()] {
    assert!(!t.is_cancelled());
  }

  let result = shutdown.co.run(UnknownReason);

  assert!(test_probe.received().is_empty(), "the functions of phase a have returned and their work has not run");
  assert!(!task_b.get().unwrap().is_cancelled());
  assert!(shutdown.advance_until(Duration::from_secs(1), || !test_probe.received().is_empty()));
  assert_eq!(test_probe.received(), ["A cancels B"]);
  assert!(task_b.get().unwrap().is_cancelled(), "the work of taskA cancelled taskB before phase b started");
  assert!(!result.is_completed(), "phase b waits for the work of its tasks");
  assert!(shutdown.advance_until(Duration::from_secs(1), || result.is_completed()));
  assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
  let messages: BTreeSet<String> = test_probe.received().into_iter().collect();
  assert_eq!(messages, BTreeSet::from(["A adds B".to_owned(), "A cancels B".to_owned()]));
  shutdown.advance_until(TICK * 10, || false);
  assert_eq!(test_probe.received().len(), 2, "a task added to a phase that has started never runs");
}

// CoordinatedShutdown must "cancel tasks across threads".
#[test]
fn coordinated_shutdown_must_cancel_tasks_across_threads() {
  let mut shutdown = Shutdown::new(vec![("a", empty_phase()), ("b", phase(&["a"]))]);
  let co: Weak<CoordinatedShutdown> = Arc::downgrade(&shutdown.co);
  let test_probe = Messages::default();

  let message_a = "concurrentA";
  let task = {
    let test_probe = test_probe.clone();
    move || {
      let (co, test_probe) = (co.clone(), test_probe.clone());
      async move {
        test_probe.tell(message_a);
        let probe = test_probe.clone();
        co.upgrade()
          .expect("the shutdown runs")
          .add_cancellable_task("b", "concurrentB", move || async move {
            probe.tell("BMessage(concurrentB)");
            TaskResult::Ok(())
          })
          .unwrap();
        TaskResult::Ok(())
      }
    }
  };

  let cancellables: Vec<Arc<dyn Cancellable>> =
    (0..20).map(|_| shutdown.co.add_cancellable_task("a", "concurrentTaskA", task.clone()).unwrap()).collect();
  let should_be_cancelled: Vec<Arc<dyn Cancellable>> = cancellables.iter().step_by(2).cloned().collect();
  let cancels: Vec<Arc<dyn Cancellable>> =
    cancellables.iter().flat_map(|_| should_be_cancelled.iter().cloned()).collect();
  let next = AtomicUsize::new(0);
  thread::scope(|scope| {
    for _ in 0..25 {
      scope.spawn(|| {
        while let Some(c) = cancels.get(next.fetch_add(1, Ordering::AcqRel)) {
          assert!(c.cancel());
        }
      });
    }
  });

  let result = shutdown.co.run(UnknownReason);
  shutdown.system.run_until_idle();
  assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
  let messages = test_probe.received();
  assert_eq!(messages.len(), 20);
  assert_eq!(
    messages.into_iter().collect::<BTreeSet<_>>(),
    BTreeSet::from([message_a.to_owned(), "BMessage(concurrentB)".to_owned()])
  );
}

// CoordinatedShutdown must "run from a given phase".
#[test]
fn coordinated_shutdown_must_run_from_a_given_phase() {
  let mut shutdown = Shutdown::new(vec![("a", empty_phase()), ("b", phase(&["a"])), ("c", phase(&["b", "a"]))]);
  let test_actor = Messages::default();
  shutdown.co.add_task("a", "a1", tell(&test_actor, "A")).unwrap();
  shutdown.co.add_task("b", "b1", tell(&test_actor, "B")).unwrap();
  shutdown.co.add_task("c", "c1", tell(&test_actor, "C")).unwrap();

  let result = shutdown.co.run_from(CustomReason, Some("b"));
  shutdown.system.run_until_idle();

  assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
  assert_eq!(test_actor.received(), ["B", "C"]);
  assert!(is_custom_reason(shutdown.co.shutdown_reason()));
}

fn is_custom_reason(reason: Option<Arc<dyn Reason>>) -> bool {
  reason.is_some_and(|reason| (&*reason as &dyn Any).is::<CustomReason>())
}

// CoordinatedShutdown must "only run once".
#[test]
fn coordinated_shutdown_must_only_run_once() {
  let mut shutdown = Shutdown::new(vec![("a", empty_phase())]);
  let test_actor = Messages::default();
  shutdown.co.add_task("a", "a1", tell(&test_actor, "A")).unwrap();
  assert!(shutdown.co.shutdown_reason().is_none());

  let first = shutdown.co.run(CustomReason);
  shutdown.system.run_until_idle();
  assert!(matches!(first.result(), Some(Ok(()))), "the run succeeds: {first:?}");
  assert!(is_custom_reason(shutdown.co.shutdown_reason()));
  assert_eq!(test_actor.received(), ["A"]);

  let second = shutdown.co.run(UnknownReason);
  assert!(matches!(second.result(), Some(Ok(()))), "the second run returns the first: {second:?}");
  assert_eq!(test_actor.received(), ["A"], "no additional A");
  assert!(is_custom_reason(shutdown.co.shutdown_reason()));
}

// CoordinatedShutdown must "continue after timeout or failure".
#[test]
fn coordinated_shutdown_must_continue_after_timeout_or_failure() {
  let mut shutdown = Shutdown::new(vec![
    ("a", empty_phase()),
    ("b", timed_phase(&["a"], Duration::from_millis(100), true, true)),
    ("c", phase(&["b", "a"])),
  ]);
  let test_actor = Messages::default();
  shutdown
    .co
    .add_task("a", "a1", {
      let test_actor = test_actor.clone();
      move || {
        test_actor.tell("A");
        ready(Err::<(), Box<dyn Error + Send + Sync>>("boom".into()))
      }
    })
    .unwrap();
  shutdown
    .co
    .add_task("a", "a2", {
      let (timers, test_actor) = (shutdown.timers(), test_actor.clone());
      // to verify that b is not performed before a also in case of failure
      move || later_on(&timers, Duration::from_millis(100), move || test_actor.tell("A"))
    })
    .unwrap();
  shutdown
    .co
    .add_task("b", "b1", {
      let test_actor = test_actor.clone();
      move || {
        test_actor.tell("B");
        pending::<TaskResult>()
      }
    })
    .unwrap();
  shutdown.co.add_task("c", "c1", tell(&test_actor, "C")).unwrap();

  let result = shutdown.co.run(UnknownReason);
  shutdown.system.run_until_idle();

  assert_eq!(test_actor.received(), ["A"], "b waits for a2 although a1 failed");
  assert!(shutdown.advance_until(Duration::from_secs(1), || test_actor.received().len() > 1));
  assert_eq!(test_actor.received(), ["A", "A", "B"]);
  assert!(shutdown.advance_until(Duration::from_secs(1), || result.is_completed()));
  assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
  assert_eq!(test_actor.received(), ["A", "A", "B", "C"]);
  let logs = shutdown.logs();
  let count = |line: &str| logs.iter().filter(|logged| *logged == line).count();
  assert_eq!(count("warning: Task [a1] failed in phase [a]: boom"), 1);
  assert_eq!(count("warning: Coordinated shutdown phase [b] timed out after 100 milliseconds"), 1);
}

// CoordinatedShutdown must "abort if recover=off".
#[test]
fn coordinated_shutdown_must_abort_if_recover_is_off() {
  let mut shutdown = Shutdown::new(vec![
    ("a", empty_phase()),
    ("b", timed_phase(&["a"], Duration::from_millis(100), false, true)),
    ("c", phase(&["b", "a"])),
  ]);
  let test_actor = Messages::default();
  shutdown
    .co
    .add_task("b", "b1", {
      let test_actor = test_actor.clone();
      move || {
        test_actor.tell("B");
        pending::<TaskResult>()
      }
    })
    .unwrap();
  shutdown.co.add_task("c", "c1", tell(&test_actor, "C")).unwrap();

  let result = shutdown.co.run(UnknownReason);
  shutdown.system.run_until_idle();

  assert_eq!(test_actor.received(), ["B"]);
  assert!(shutdown.advance_until(Duration::from_secs(1), || result.is_completed()));
  match result.result() {
    | Some(Err(error)) => assert!(error.downcast_ref::<TimeoutError>().is_some(), "{error}"),
    | other => panic!("the run fails with a TimeoutError: {other:?}"),
  }
  shutdown.advance_until(Duration::from_millis(100), || false);
  assert_eq!(test_actor.received(), ["B"], "C not run");
}

// CoordinatedShutdown must "skip tasks in disabled phase".
#[test]
fn coordinated_shutdown_must_skip_tasks_in_disabled_phase() {
  let mut shutdown = Shutdown::new(vec![
    ("a", empty_phase()),
    ("b", timed_phase(&["a"], Duration::from_millis(100), false, false)),
    ("c", phase(&["b", "a"])),
  ]);
  let test_actor = Messages::default();
  shutdown
    .co
    .add_task("b", "b1", {
      let test_actor = test_actor.clone();
      move || {
        test_actor.tell("B");
        ready(Err::<(), Box<dyn Error + Send + Sync>>("Was expected to not be executed".into()))
      }
    })
    .unwrap();
  shutdown.co.add_task("c", "c1", tell(&test_actor, "C")).unwrap();

  let result = shutdown.co.run(UnknownReason);
  shutdown.system.run_until_idle();

  assert_eq!(test_actor.received(), ["C"]);
  assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
  let logs = shutdown.logs();
  assert_eq!(
    logs.iter().filter(|logged| logged.starts_with("info: Phase [b] disabled through configuration")).count(),
    1
  );
}

// CoordinatedShutdown must "be possible to add tasks in later phase from task
// in earlier phase".
#[test]
fn coordinated_shutdown_must_be_possible_to_add_tasks_in_later_phase_from_task_in_earlier_phase() {
  let mut shutdown = Shutdown::new(vec![("a", empty_phase()), ("b", phase(&["a"]))]);
  let co: Weak<CoordinatedShutdown> = Arc::downgrade(&shutdown.co);
  let test_actor = Messages::default();
  shutdown
    .co
    .add_task("a", "a1", {
      let test_actor = test_actor.clone();
      move || {
        test_actor.tell("A");
        co.upgrade().expect("the shutdown runs").add_task("b", "b1", tell(&test_actor, "B")).unwrap();
        ready(TaskResult::Ok(()))
      }
    })
    .unwrap();

  let result = shutdown.co.run(UnknownReason);
  shutdown.system.run_until_idle();

  assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
  assert_eq!(test_actor.received(), ["A", "B"]);
}

// The cases that run the coordinated shutdown of a new system. The original
// starts it with the spec's config, which is the default one here.

fn new_system(config: CoordinatedShutdownConfig) -> ActorSystem {
  let settings = CoordinatedShutdownSettings::try_from(config).expect("the config is valid");
  let setup = ActorSystemSetup::empty().with_setup(settings);
  ActorSystem::with_setup("CoordinatedShutdownSpec", Arc::new(ChannelBoundary::new()), setup)
}

fn is_reason<R: Reason>(reason: Option<Arc<dyn Reason>>) -> bool {
  reason.is_some_and(|reason| (&*reason as &dyn Any).is::<R>())
}

// CoordinatedShutdown must "terminate ActorSystem".
#[test]
fn coordinated_shutdown_must_terminate_actor_system() {
  let mut sys = new_system(CoordinatedShutdownConfig::default());
  let co = sys.register_extension(&CoordinatedShutdownId).expect("the extension is created");

  let result = co.run(CustomReason);
  sys.run_until_idle();

  assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
  assert!(sys.when_terminated().is_completed());
  assert!(is_reason::<CustomReason>(co.shutdown_reason()));
}

// CoordinatedShutdown must "be run by ActorSystem.terminate".
#[test]
fn coordinated_shutdown_must_be_run_by_actor_system_terminate() {
  let mut sys = new_system(CoordinatedShutdownConfig::default());

  sys.terminate();
  sys.run_until_idle();

  assert!(sys.when_terminated().is_completed());
  let co = sys.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  assert!(is_reason::<ActorSystemTerminateReason>(co.shutdown_reason()));
}

// CoordinatedShutdown must "not be run by ActorSystem.terminate when
// run-by-actor-system-terminate=off".
#[test]
fn coordinated_shutdown_must_not_be_run_by_actor_system_terminate_when_run_by_actor_system_terminate_is_off() {
  let mut sys = new_system(CoordinatedShutdownConfig {
    run_by_actor_system_terminate: false,
    ..CoordinatedShutdownConfig::default()
  });

  sys.terminate();
  sys.run_until_idle();

  assert!(sys.when_terminated().is_completed());
  let co = sys.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  assert!(co.shutdown_reason().is_none());
}

/// A system whose shutdown adds the phases a and b after
/// `before-actor-system-terminate` (the original's `withCoordinatedShutdown`).
fn with_coordinated_shutdown(block: impl FnOnce(&mut ActorSystem, &CoordinatedShutdown)) {
  let mut config = CoordinatedShutdownConfig::default();
  config
    .phases
    .insert("a".to_owned(), timed_phase(&["before-actor-system-terminate"], Duration::from_secs(10), false, true));
  config.phases.insert("b".to_owned(), timed_phase(&["a"], Duration::from_secs(10), false, true));
  let mut system = new_system(config);
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  block(&mut system, &co);
}

/// Drives `system` until `result` has ended, as the original's `futureValue`
/// waits for it.
fn future_value(system: &mut ActorSystem, result: &CoordinatedShutdownFuture) -> Option<Result<(), String>> {
  system.run_until_idle();
  result.result().map(|outcome| outcome.map_err(|error| error.to_string()))
}

const NO_MESSAGE: Duration = Duration::from_millis(100);

// CoordinatedShutdown must "support actor termination tasks with a stop
// message".
#[test]
fn coordinated_shutdown_must_support_actor_termination_tasks_with_a_stop_message() {
  with_coordinated_shutdown(|system, co| {
    let mut actor_to_watch = TestProbe::new(system);
    co.add_actor_termination_task(
      "before-actor-system-terminate",
      "a1",
      &actor_to_watch.ref_handle(),
      Some(Message::new("stop")),
    )
    .unwrap();
    let result = co.run(UnknownReason);
    actor_to_watch.expect_msg(&"stop");
    assert!(!result.is_completed());
    actor_to_watch.ref_handle().tell(PoisonPill, system.dead_letters());
    assert_eq!(future_value(system, &result), Some(Ok(())));
  });
}

// CoordinatedShutdown must "support actor termination tasks without a stop
// message".
#[test]
fn coordinated_shutdown_must_support_actor_termination_tasks_without_a_stop_message() {
  with_coordinated_shutdown(|system, co| {
    let mut actor_to_watch = TestProbe::new(system);
    co.add_actor_termination_task("before-actor-system-terminate", "a1", &actor_to_watch.ref_handle(), None).unwrap();
    let result = co.run(UnknownReason);
    actor_to_watch.expect_no_message(TestTimeFactor::from_env().dilated(NO_MESSAGE));
    assert!(!result.is_completed());
    actor_to_watch.ref_handle().tell(PoisonPill, system.dead_letters());
    assert_eq!(future_value(system, &result), Some(Ok(())));
  });
}

// CoordinatedShutdown must "support actor termination tasks for actors that
// are already shutdown".
#[test]
fn coordinated_shutdown_must_support_actor_termination_tasks_for_actors_that_are_already_shutdown() {
  with_coordinated_shutdown(|system, co| {
    let mut test_actor = TestProbe::new(system);
    let actor_to_watch = TestProbe::new(system);
    test_actor.watch(&actor_to_watch.ref_handle());
    actor_to_watch.ref_handle().tell(PoisonPill, system.dead_letters());
    system.run_until_idle();
    assert_eq!(test_actor.expect_msg_type::<Terminated>().target(), &actor_to_watch.ref_handle());
    co.add_actor_termination_task("before-actor-system-terminate", "a1", &actor_to_watch.ref_handle(), None).unwrap();
    let result = co.run(UnknownReason);
    assert_eq!(future_value(system, &result), Some(Ok(())));
  });
}

// CoordinatedShutdown must "allow watching the same actor twice in the same
// phase".
#[test]
fn coordinated_shutdown_must_allow_watching_the_same_actor_twice_in_the_same_phase() {
  with_coordinated_shutdown(|system, co| {
    let mut actor_to_watch = TestProbe::new(system);
    co.add_actor_termination_task(
      "before-actor-system-terminate",
      "a1",
      &actor_to_watch.ref_handle(),
      Some(Message::new("stop1")),
    )
    .unwrap();
    co.add_actor_termination_task(
      "before-actor-system-terminate",
      "a2",
      &actor_to_watch.ref_handle(),
      Some(Message::new("stop2")),
    )
    .unwrap();
    let result = co.run(UnknownReason);
    let mut received =
      vec![actor_to_watch.expect_msg_type::<&'static str>(), actor_to_watch.expect_msg_type::<&'static str>()];
    received.sort_unstable();
    assert_eq!(received, ["stop1", "stop2"]);
    actor_to_watch.ref_handle().tell(PoisonPill, system.dead_letters());
    assert_eq!(future_value(system, &result), Some(Ok(())));
  });
}

// CoordinatedShutdown must "allow watching the same actor twice in different
// phases".
#[test]
fn coordinated_shutdown_must_allow_watching_the_same_actor_twice_in_different_phases() {
  with_coordinated_shutdown(|system, co| {
    let mut actor_to_watch = TestProbe::new(system);
    // arbitrary phase that runs before the phase of b1
    co.add_actor_termination_task("service-stop", "a1", &actor_to_watch.ref_handle(), Some(Message::new("stopa")))
      .unwrap();
    // no stop message because it's just going to end up being dead lettered
    co.add_actor_termination_task("before-actor-system-terminate", "b1", &actor_to_watch.ref_handle(), None).unwrap();
    let result = co.run(UnknownReason);
    actor_to_watch.expect_msg(&"stopa");
    actor_to_watch.expect_no_message(TestTimeFactor::from_env().dilated(NO_MESSAGE));
    actor_to_watch.ref_handle().tell(PoisonPill, system.dead_letters());
    assert_eq!(future_value(system, &result), Some(Ok(())));
  });
}

type HookFn = Box<dyn FnOnce() + Send + 'static>;

/// Mock `ShutdownHooks` registry mirroring `JvmHookTest.mockRuntime`
/// (`CoordinatedShutdownSpec.scala:769-795`).
struct MockShutdownHooks {
  next_id: AtomicU64,
  hooks: Mutex<BTreeMap<ShutdownHookId, HookFn>>,
}

impl MockShutdownHooks {
  fn new() -> Self {
    Self { next_id: AtomicU64::new(1), hooks: Mutex::new(BTreeMap::new()) }
  }

  fn count(&self) -> usize {
    self.hooks.lock().unwrap().len()
  }
}

impl ShutdownHooks for MockShutdownHooks {
  fn add_hook(&self, _name: &str, hook: HookFn) -> Result<ShutdownHookId, ShutdownHookError> {
    let id = ShutdownHookId::new(self.next_id.fetch_add(1, Ordering::AcqRel));
    self.hooks.lock().unwrap().insert(id, hook);
    Ok(id)
  }

  fn remove_hook(&self, id: ShutdownHookId) -> Result<bool, ShutdownHookError> {
    Ok(self.hooks.lock().unwrap().remove(&id).is_some())
  }
}

struct HookBoundary {
  inner: ChannelBoundary,
  hooks: Arc<MockShutdownHooks>,
}

impl ShardBoundary for HookBoundary {
  fn shutdown_hooks(&self) -> Option<Arc<dyn ShutdownHooks>> {
    Some(Arc::clone(&self.hooks) as Arc<dyn ShutdownHooks>)
  }

  fn post(&self, envelope: Envelope) {
    self.inner.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.inner.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn close(&self) {
    self.inner.close();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.inner.monotonic_time()
  }
}

/// Shared harness mirroring `JvmHookTest`
/// (`CoordinatedShutdownSpec.scala:761-807`).
fn run_jvm_hook_test(
  system_name: &str,
  config: CoordinatedShutdownConfig,
  jvm_shutdown_hooks: bool,
  with_system_running: impl FnOnce(&mut ActorSystem, &CoordinatedShutdown, &MockShutdownHooks),
) {
  let settings = CoordinatedShutdownSettings::try_from(config).expect("the config is valid");
  let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(ShutdownHooksSettings::new(jvm_shutdown_hooks));
  let hooks = Arc::new(MockShutdownHooks::new());
  let boundary = Arc::new(HookBoundary { inner: ChannelBoundary::new(), hooks: Arc::clone(&hooks) });
  let mut new_system = ActorSystem::with_setup(system_name, boundary, setup);
  let cs = new_system.register_extension(&CoordinatedShutdownId).expect("the extension is created");

  with_system_running(&mut new_system, &cs, &hooks);

  new_system.terminate();
  new_system.run_until_idle();
  assert!(new_system.when_terminated().is_completed());
  assert_eq!(hooks.count(), 0, "all shutdown hooks must be removed after system termination");
}

// CoordinatedShutdown must "add and remove user JVM hooks with
// run-by-jvm-shutdown-hook = off, terminate-actor-system = off"
// (CoordinatedShutdownSpec.scala:585-600).
#[test]
fn coordinated_shutdown_must_add_and_remove_user_jvm_hooks_with_run_by_hook_off_terminate_off() {
  let config = CoordinatedShutdownConfig {
    run_by_shutdown_hook: false,
    terminate_actor_system: false,
    run_by_actor_system_terminate: false,
    ..CoordinatedShutdownConfig::default()
  };
  run_jvm_hook_test("CoordinatedShutdownSpec-JvmHooks-1", config, true, |_sys, cs, hooks| {
    let cancellable = cs.add_cancellable_jvm_shutdown_hook(|| {});
    assert_eq!(hooks.count(), 1); // one user, none from system
    assert!(cancellable.cancel());
  });
}

// CoordinatedShutdown must "add and remove user JVM hooks with
// run-by-jvm-shutdown-hook = on, terminate-actor-system = off"
// (CoordinatedShutdownSpec.scala:602-618).
#[test]
fn coordinated_shutdown_must_add_and_remove_user_jvm_hooks_with_run_by_hook_on_terminate_off() {
  let config = CoordinatedShutdownConfig {
    run_by_shutdown_hook: true,
    terminate_actor_system: false,
    run_by_actor_system_terminate: false,
    ..CoordinatedShutdownConfig::default()
  };
  run_jvm_hook_test("CoordinatedShutdownSpec-JvmHooks-2", config, true, |_sys, cs, hooks| {
    let cancellable = cs.add_cancellable_jvm_shutdown_hook(|| {});
    assert_eq!(hooks.count(), 2); // one user, one from system
    assert!(cancellable.cancel());
  });
}

// CoordinatedShutdown must "add and remove user JVM hooks with
// run-by-jvm-shutdown-hook = on, terminate-actor-system = on"
// (CoordinatedShutdownSpec.scala:620-633).
#[test]
fn coordinated_shutdown_must_add_and_remove_user_jvm_hooks_with_run_by_hook_on_terminate_on() {
  let config = CoordinatedShutdownConfig {
    run_by_shutdown_hook: true,
    terminate_actor_system: true,
    ..CoordinatedShutdownConfig::default()
  };
  run_jvm_hook_test("CoordinatedShutdownSpec-JvmHooks-3", config, true, |_sys, cs, hooks| {
    let cancellable = cs.add_cancellable_jvm_shutdown_hook(|| {});
    assert_eq!(hooks.count(), 2); // one user, one from actor system
    assert!(cancellable.cancel());
  });
}

// CoordinatedShutdown must "add and remove user JVM hooks with
// run-by-jvm-shutdown-hook = on, pekko.jvm-shutdown-hooks = off"
// (CoordinatedShutdownSpec.scala:635-649).
#[test]
fn coordinated_shutdown_must_add_and_remove_user_jvm_hooks_with_run_by_hook_on_jvm_shutdown_hooks_off() {
  let config = CoordinatedShutdownConfig { run_by_shutdown_hook: true, ..CoordinatedShutdownConfig::default() };
  run_jvm_hook_test("CoordinatedShutdownSpec-JvmHooks-4", config, false, |_sys, cs, hooks| {
    let cancellable = cs.add_cancellable_jvm_shutdown_hook(|| {});
    assert_eq!(hooks.count(), 1); // one user, none from actor system
    assert!(cancellable.cancel());
  });
}

// CoordinatedShutdown must "access extension after system termination"
// (CoordinatedShutdownSpec.scala:651-663).
#[test]
fn coordinated_shutdown_must_access_extension_after_system_termination() {
  let config = CoordinatedShutdownConfig {
    run_by_shutdown_hook: true,
    terminate_actor_system: true,
    ..CoordinatedShutdownConfig::default()
  };
  run_jvm_hook_test("CoordinatedShutdownSpec-terminated", config, true, |new_system, _cs, hooks| {
    new_system.terminate();
    new_system.run_until_idle();
    assert!(new_system.when_terminated().is_completed());
    assert!(new_system.register_extension(&CoordinatedShutdownId).is_ok());
    assert_eq!(hooks.count(), 0);
  });
}
