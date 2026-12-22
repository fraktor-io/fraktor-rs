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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala
//
// Three of the original's twenty cases, the ones that rest on the failure
// and the stop of the user guardian (#335, design
// docs/design/issue-234-multithread-executor.md section 11.13.21, T1 to T3):
// "shut down when /user fails" (lines 331-337), "allow configuration of
// guardian supervisor strategy" (lines 353-374) and "shut down when /user
// escalates" (lines 376-392). The case "Scala's Using automatically
// terminates ActorSystem" is carried in `actor_system_scala213_plus_spec.rs`.
//
// Four additional cases cover system termination callbacks (#480,
// `ActorSystemSpec.scala:215-289`, P1 to P4): "run termination callbacks in
// order", "awaitTermination after termination callbacks", "throw
// RejectedExecutionException when shutdown", and "throw
// RejectedExecutionException or run termination callback when shutting down".
//
// Case 8, "return isTerminated status correctly" (lines 253-264), was added,
// and cases 7, 10, 14 and 18 were brought back to the original's
// observations (#729, a child of #201; design
// docs/design/issue-201-actor-system-spec.md). Case 11, "reliably create
// waves of actors" (lines 291-296), was added once #753 made a stop and a
// start under a parent with many children independent of their number
// (design docs/design/issue-753-top-level-actor-waves.md).
//
// Cases 1 to 3, "reject common invalid names" (lines 138-153), "reject all
// invalid names" (lines 155-161) and "allow valid names" (lines 163-165), and
// case 15, "close method terminates ActorSystem" (lines 339-343), were added
// with the check of the system name and `close()` (#730, a child of #201).
// Case 9 now closes its system with `close()`, as the original does.
//
// Cases 4 and 5 (#731, a child of #201), "log dead letters" (lines 167-189)
// and "log dead letters sent without sender reference" (lines 191-213), were
// added with the dead letter warning of the original's `TestEventListener`
// (`TestEventListener.scala:570-580`), which the test kit's
// `EventSinkRegistry` raises for each dead letter the system hands it.
//
// Case 20, "not include username in toString" (lines 412-428), was added
// with the system's `Settings` and their redacted text (#735, a child of
// #201; design docs/design/issue-735-settings-to-string.md).
//
// Cases 12 and 13 (#5, #29, #30), "find actors that just have been created"
// (lines 298-301, with `FastActor` and `SlowDispatcher` at lines 79-128) and
// "reliable deny creation of actors while shutting down" (lines 303-329),
// complete all 20 upstream cases (19 in this file + 1 carried in
// `actor_system_scala213_plus_spec.rs`).
//
// Differences from the original:
// - Each case builds its own system named `Stop`, as the original does, the
//   way `FraktorSpec` builds its system (design 11.13.21, decision 5): a
//   `ChannelBoundary`, which supplies the standard failure catcher, an
//   `EventSinkRegistry` for `EventFilter`, and the wait driver. The original's
//   `pekko.actor.guardian-supervisor-strategy` is the typed
//   `GuardianSupervisorStrategy` setup, which holds the function that
//   creates the strategy, as the original's configurator class does.
// - The original waits for `whenTerminated` (cases 7, 10, 14 and 18); the port
//   waits for `when_terminated()` with the same limit, or with
//   `TERMINATION_WAIT` where the original waits without one.
// - Cases 6, 7, 8 and 10 wait for the end the way the original does (its
//   latch, `whenTerminated` or the future `terminate()` returns) instead of
//   reading it right after `terminate()`, so they hold whether `terminate()`
//   ends the system before it returns or only starts the end, as the
//   original's does (`ActorSystem.scala:1120-1135`). Each system attaches the
//   wait driver, so the wait drives it on the test's thread. Case 6 waits for
//   `when_terminated()` in place of the original's latch: the callbacks have
//   all run once it completes (case 7).
// - Case 7: the original's scheduler calls `terminate()` on another thread
//   200 ms later. A system is driven from one thread until stage 5 of #234
//   (#256), so the test calls `terminate()` itself and checks the order the
//   original checks: the callback has run before `whenTerminated` completes.
// - An `EventFilter` without `occurrences` does not count the events in the
//   original (`TestEventListener.scala:107-110`, `:199`); the port's default
//   is `usize::MAX`, which likewise leaves the count unchecked, and its
//   `intercept_any` keeps the mute-only form. `EventFilter[Exception]("hello")` is
//   `EventFilter::typed(core::any::type_name::<&str>()).with_message("hello")`: the
//   port publishes a literal panic with the `&str` payload type name.
// - The original's `ActorSystemSpec$Strategy` escalates every failure; the
//   port returns `Directive::Escalate` directly (#398, #395), so `/user` fails
//   with the child's cause ("hello") without publishing the child's failure a
//   second time.
// - "shut down when /user escalates" also checks that the top-level actor
//   ran `post_stop`, which the original does not check.
// - Case 11: the original's `Waves` calls `context.system.actorOf`; the port
//   creates the top-level actor through the system handle with `/user` as
//   the parent, which #688 made callable from `receive` on the same thread.
//   The asks wait 20 seconds and the test 25 seconds in all, as in the
//   original. A failed wait also reports how long the waves took and how
//   many `Terminator`s were created and stopped, which the original does not
//   count.
// - Cases 1 to 3: the original's `ActorSystem(name)` throws
//   `IllegalArgumentException`; the port calls `ActorSystem::try_new`, which
//   returns `InvalidActorSystemNameException` with the original's message.
//   Case 2 is ScalaCheck's `forAll` over arbitrary strings; the port draws
//   1000 names from `SplitMix64` with a fixed seed, mixing ASCII word
//   characters, punctuation, whitespace, control characters and characters
//   outside ASCII, and skips a valid name as the original's `whenever` does.
// - Cases 9 and 15: `close()` returns `Err` when the wait of 60 seconds
//   expires, where the original throws `TimeoutException`, so the port
//   expects `Ok`.
// - Cases 4 and 5: the original's patterns are regular expressions; the port
//   knows the exact display of both handles and matches the start or the
//   whole of the text instead, which checks more than the pattern does. The
//   original builds its own system with `pekko.loglevel=INFO` and the test
//   configuration; the port builds a `FraktorSpec`, whose system logs dead
//   letters at that level. `probe.expectTerminated(a)` is a `Terminated`
//   that names `a`.
// - Case 12: the original overrides `Dispatcher.registerForExecution` in a
//   custom `SlowDispatcher` configurator to hold the caller on a `TestLatch`
//   until `FastActor`'s constructor selects its new child; the port wraps a
//   `ThreadPoolExecutorFactory` via `DispatcherExecutor` to hold the first
//   submission on a cross-thread latch until `FastActor::pre_start` creates
//   and selects its child, and verifies the hook fired and the child was
//   identified.
// - Case 13: the original schedules `system.terminate()` on the system's
//   multithreaded default dispatcher after 100 ms while the test thread loops
//   calling `actorOf`; the port configures a multithreaded default dispatcher
//   and schedules `WeakActorSystem::terminate()` on `system.execution_context()`
//   with `FRAKTOR_TEST_TIME_FACTOR` dilation, verifying monotonic refusal once
//   shutdown begins and termination of every created actor.
// - Case 20: the port has no HOCON configuration. The original's
//   `pekko.test.java.property.home = "${user.home}"` is a setup the test adds,
//   whose `Debug` form the settings render, and the JVM's `user.name` and
//   `user.home` are the environment variables that name them.

use core::any;
use core::error;
use core::num::NonZeroUsize;
use fraktor_actor::adaptor;
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::support::SplitMix64;
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{
  ActorSystem, InvalidActorSystemNameException, RejectedExecutionException,
};
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::UnsupportedOperationException;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, GuardianSupervisorStrategy, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::ActorIdentity;
use fraktor_actor_kernel::kernel::actor::Identify;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, WakeSignal};
use fraktor_testkit::event_filter::{EventFilter, EventSinkRegistry};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::{TestKit, TestProbe};

const SYSTEM_NAME: &str = "Stop";

/// The limit the port puts on a wait the original makes with
/// `Duration.Inf`: a test that would hang fails instead.
const TERMINATION_WAIT: Duration = Duration::from_secs(10);

/// The system of a case, built as `FraktorSpec` builds its own. The
/// `ChannelBoundary` supplies the standard failure catcher, so a panic is a
/// failure the executor decides.
fn kit(setup: ActorSystemSetup) -> TestKit {
  let system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);
  system.set_event_sink(Arc::new(EventSinkRegistry::new()));
  adaptor::attach_wait_driver(&system);
  TestKit::new(system)
}

fn user_path() -> ActorPath {
  ActorPath::from_string(&format!("fraktor://{SYSTEM_NAME}")).expect("the root path parses").with_child("user")
}

/// The original's anonymous actor that throws `Exception("hello")` on
/// "die". It counts its `post_stop`.
struct Dying {
  stopped: Arc<AtomicUsize>,
}

impl Actor for Dying {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"die"), "hello");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.stopped.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn dying(stopped: &Arc<AtomicUsize>) -> Props {
  let stopped = Arc::clone(stopped);
  Props::new(move || Dying { stopped: Arc::clone(&stopped) })
}

/// The original's `ActorSystemSpec$Strategy`: a one-for-one strategy that
/// escalates every failure.
fn escalating_strategy() -> SupervisorStrategy {
  SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Escalate)
}

// Original: "shut down when /user fails"
#[test]
fn shuts_down_when_user_fails() {
  let mut kit = kit(ActorSystemSetup::empty());
  let user = kit.system().actor_selection(&user_path());
  let sender = kit.system().dead_letters();

  EventFilter::typed("ActorKilledException").intercept_any(kit.system_mut(), move || user.tell(Kill, sender));

  // Original: `Await.ready(system.whenTerminated, Duration.Inf)`.
  assert!(
    kit.system().when_terminated().try_await_result(TestTimeFactor::from_env().dilated(TERMINATION_WAIT)).is_ok(),
    "the system did not end after /user failed"
  );
}

// Original: "allow configuration of guardian supervisor strategy"
#[test]
fn allows_configuration_of_the_guardian_supervisor_strategy() {
  let setup =
    ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(SupervisorStrategy::stopping_strategy));
  let mut kit = kit(setup);
  let stopped = Arc::new(AtomicUsize::new(0));
  let a = kit.system_mut().actor_of(dying(&stopped));
  let mut probe = TestProbe::new(kit.system_mut());
  probe.watch(&a);

  let target = a.clone();
  let sender = kit.system().dead_letters();
  EventFilter::typed(any::type_name::<&str>())
    .with_message("hello")
    .with_occurrences(1)
    .intercept(kit.system_mut(), move || target.tell("die", sender));

  let terminated: Terminated = probe.expect_msg_type();
  assert_eq!(terminated.target(), &a);
  assert!(terminated.existence_confirmed());
  assert!(!terminated.address_terminated());
  assert!(!kit.system().is_terminated(), "the system ended after a top-level actor was stopped");
  kit.system_mut().terminate();
}

// Original: "shut down when /user escalates"
#[test]
fn shuts_down_when_user_escalates() {
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(escalating_strategy));
  let mut kit = kit(setup);
  let stopped = Arc::new(AtomicUsize::new(0));
  let a = kit.system_mut().actor_of(dying(&stopped));
  let sender = kit.system().dead_letters();

  EventFilter::typed(any::type_name::<&str>())
    .with_message("hello")
    .with_occurrences(1)
    .intercept(kit.system_mut(), move || a.tell("die", sender));

  // Original: `Await.ready(system.whenTerminated, Duration.Inf)`.
  assert!(
    kit.system().when_terminated().try_await_result(TestTimeFactor::from_env().dilated(TERMINATION_WAIT)).is_ok(),
    "the system did not end after /user escalated"
  );
  assert_eq!(stopped.load(Ordering::SeqCst), 1, "the top-level actor did not run post_stop once");
}

/// Starts a `Terminator` and waits until "run" has stopped it, as both dead
/// letter cases do before they send to it (ActorSystemSpec.scala:172-176,
/// :196-200).
fn stopped_terminator(spec: &mut FraktorSpec, probe: &mut TestProbe) -> ActorRef {
  let stopped = Arc::new(AtomicUsize::new(0));
  let a = spec.system_mut().actor_of(Props::new(move || Terminator { stopped: Arc::clone(&stopped) }));
  probe.watch(&a);
  a.tell("run", probe.ref_handle());
  let terminated: Terminated = probe.expect_msg_type();
  assert_eq!(terminated.target(), &a);
  a
}

// Original: "log dead letters" (ActorSystemSpec.scala:167-189)
//
// The INFO line comes from the system's dead letter listener; the WARNING
// from the test kit's `TestEventListener` port, which names the sender.
#[test]
fn logs_dead_letters() {
  let mut spec = FraktorSpec::new("LogDeadLetters");
  let mut probe = TestProbe::new(spec.system_mut());
  let a = stopped_terminator(&mut spec, &mut probe);

  let probe_ref = probe.ref_handle();
  let info = EventFilter::info()
    .pattern(r"from Actor\[fraktor://LogDeadLetters/system/testProbe.*not delivered")
    .with_occurrences(1);
  let warning = EventFilter::warning()
    .pattern(r"received dead letter from Actor\[fraktor://LogDeadLetters/system/testProbe")
    .with_occurrences(1);
  spec.intercept(&info, |spec| {
    spec.intercept(&warning, |_| {
      a.tell("boom", probe_ref.clone());
    });
  });
  spec.terminate();
}

// Original: "log dead letters sent without sender reference" (ActorSystemSpec.scala:191-213)
//
// `ActorRef.noSender` becomes the system's dead letters handle in the
// original's dead letter, and the port sends with that handle.
#[test]
fn logs_dead_letters_sent_without_sender_reference() {
  let mut spec = FraktorSpec::new("LogDeadLetters");
  let mut probe = TestProbe::new(spec.system_mut());
  let a = stopped_terminator(&mut spec, &mut probe);

  let no_sender = spec.system().dead_letters();
  let info = EventFilter::info().pattern(".*not delivered").with_occurrences(1);
  let warning = EventFilter::warning().pattern("received dead letter: boom").with_occurrences(1);
  spec.intercept(&info, |spec| {
    spec.intercept(&warning, |_| {
      a.tell("boom", no_sender.clone());
    });
  });
  spec.terminate();
}

// Original: "run termination callbacks in order" (ActorSystemSpec.scala:215-235, R1/P1)
#[test]
fn runs_termination_callbacks_in_order() {
  let system = ActorSystem::new("TerminationCallbacks", Arc::new(ChannelBoundary::new()));
  adaptor::attach_wait_driver(&system);
  let order = Arc::new(Mutex::new(Vec::new()));

  for index in 1..=10_u64 {
    let order = Arc::clone(&order);
    system
      .register_on_termination(move || {
        thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(index % 3)));
        order.lock().expect("order lock").push(index);
      })
      .expect("live system accepts termination callback");
  }

  system.terminate();
  // Original: `Await.ready(latch, 5.seconds)`.
  assert!(
    system.when_terminated().try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(5))).is_ok(),
    "the termination callbacks did not run in time"
  );

  assert_eq!(*order.lock().expect("order lock"), vec![10, 9, 8, 7, 6, 5, 4, 3, 2, 1]);
}

// Original: "awaitTermination after termination callbacks" (ActorSystemSpec.scala:237-251, R2/P2)
#[test]
fn completes_termination_after_termination_callbacks() {
  let system = ActorSystem::new("AwaitTermination", Arc::new(ChannelBoundary::new()));
  adaptor::attach_wait_driver(&system);
  let when_terminated = system.when_terminated();
  let callback_was_run = Arc::new(AtomicBool::new(false));
  let completed_during_callback = Arc::new(AtomicBool::new(true));
  let flag = Arc::clone(&callback_was_run);
  let seen = Arc::clone(&completed_during_callback);
  let future = when_terminated.clone();

  system
    .register_on_termination(move || {
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
      seen.store(future.is_completed(), Ordering::SeqCst);
      flag.store(true, Ordering::SeqCst);
    })
    .expect("live system accepts termination callback");

  assert!(!callback_was_run.load(Ordering::SeqCst));
  system.terminate();

  // Original: `Await.ready(system2.whenTerminated, 5.seconds)`.
  assert!(
    when_terminated.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(5))).is_ok(),
    "the system did not end in time"
  );
  assert!(callback_was_run.load(Ordering::SeqCst), "whenTerminated completed before the callback ran");
  assert!(
    !completed_during_callback.load(Ordering::SeqCst),
    "whenTerminated was already complete while the callback ran"
  );
}

// Original: "throw RejectedExecutionException when shutdown" (ActorSystemSpec.scala:266-273, R3/P3)
#[test]
fn rejects_termination_callback_when_already_terminated() {
  let mut system = ActorSystem::new("TerminationCallbacksShutdown", Arc::new(ChannelBoundary::new()));
  system.close().expect("close ends the system");

  let ran = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&ran);
  let result: Result<(), RejectedExecutionException> = system.register_on_termination(move || {
    flag.store(true, Ordering::SeqCst);
  });

  let error = result.expect_err("terminated system must reject registration");
  let _: &dyn error::Error = &error;
  assert_eq!(error.to_string(), "ActorSystem already terminated.");
  assert!(!ran.load(Ordering::SeqCst), "rejected callback must not run");
}

// Original: "throw RejectedExecutionException or run termination callback when shutting down"
// (ActorSystemSpec.scala:275-289, R4/P4)
//
// As in the original, the callback is registered right after `terminate()`:
// it is either rejected or run, and either way exactly once.
#[test]
fn runs_or_rejects_termination_callback_when_shutting_down() {
  let system = ActorSystem::new("RejectedExecution-2", Arc::new(ChannelBoundary::new()));
  adaptor::attach_wait_driver(&system);
  let count = Arc::new(AtomicUsize::new(0));

  system.terminate();
  let ran = Arc::clone(&count);
  match system.register_on_termination(move || {
    ran.fetch_add(1, Ordering::SeqCst);
  }) {
    | Ok(()) => {},
    | Err(error) => {
      assert_eq!(error.to_string(), "ActorSystem already terminated.");
      count.fetch_add(1, Ordering::SeqCst);
    },
  }

  // Original: `Await.ready(system2.whenTerminated, 10.seconds)`.
  assert!(
    system.when_terminated().try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(10))).is_ok(),
    "the system did not end in time"
  );
  assert_eq!(count.load(Ordering::SeqCst), 1, "callback must either run once or be rejected once");
}

// Original: "return isTerminated status correctly" (ActorSystemSpec.scala:253-264)
//
// The same observation is in `when_terminated_test.rs`; the node keeps one
// file, so the case is here as well. `theSameInstanceAs` is the equality of
// the two `Terminated` values.
#[test]
fn returns_is_terminated_status_correctly() {
  let system = ActorSystem::new("IsTerminatedStatus", Arc::new(ChannelBoundary::new()));
  adaptor::attach_wait_driver(&system);
  let root = ActorPath::from_string("fraktor://IsTerminatedStatus").expect("the root path parses");
  let wt = system.when_terminated();
  assert!(!wt.is_completed(), "the end must not be complete while the system runs");

  let f = system.terminate();
  // Original: `Await.result(wt, 10.seconds)`.
  let terminated = wt
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(10)))
    .expect("the system did not end in time")
    .expect("a normal end");
  assert!(system.when_terminated().is_completed());
  assert_eq!(terminated.target().path(), root);
  assert!(terminated.address_terminated());
  assert!(terminated.existence_confirmed());
  // Original: `Await.result(f, 10.seconds)`.
  let from_terminate = f
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(10)))
    .expect("terminate answers the same end")
    .expect("a normal end");
  assert_eq!(terminated, from_terminate);
}

/// The original's `ActorSystemSpec.Terminator`: stops itself on "run".
/// The port also counts its stop, for the report of a failed wait.
struct Terminator {
  stopped: Arc<AtomicUsize>,
}

impl Actor for Terminator {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "run" {
      let me = context.self_ref();
      context.stop(&me);
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.stopped.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// How many `Terminator`s the waves have created and how many have stopped.
#[derive(Clone, Default)]
struct WaveCounts {
  created: Arc<AtomicUsize>,
  stopped: Arc<AtomicUsize>,
}

/// The original's `ActorSystemSpec.Waves`. On a number `n` it creates `n`
/// top-level `Terminator`s from inside `receive`, watches them, and answers
/// "done" to the asker once every one of them has stopped.
///
/// The original calls `context.system.actorOf`; the port creates the
/// top-level actor through the system handle with `/user` as the parent,
/// which #688 made callable from `receive` on the same thread.
struct Waves {
  master: Option<ActorRef>,
  terminators: HashSet<ActorRef>,
  counts: WaveCounts,
}

impl Actor for Waves {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&count) = message.downcast_ref::<i32>() {
      self.master = Some(context.sender());
      let system = context.system();
      let user = system.resolve_actor_ref(&context.self_ref().path().parent());
      for _ in 0..count {
        let stopped = Arc::clone(&self.counts.stopped);
        let man = system.spawn_child(
          &user,
          Props::new(move || Terminator { stopped: Arc::clone(&stopped) }),
          None,
          SupervisorStrategy::default_strategy(),
        );
        self.counts.created.fetch_add(1, Ordering::SeqCst);
        context.watch(&man);
        man.tell("run", context.self_ref());
        self.terminators.insert(man);
      }
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if self.terminators.remove(terminated.target()) && self.terminators.is_empty() {
        if let Some(master) = &self.master {
          master.tell("done", context.self_ref());
        }
        let me = context.self_ref();
        context.stop(&me);
      }
    };
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    if let Some(master) = &self.master {
      let cause = reason.message().unwrap_or("<panic>");
      master.tell(format!("failed with {cause} while processing {message:?}"), context.self_ref());
    }
    let me = context.self_ref();
    context.stop(&me);
    Ok(())
  }
}

// Original: "reliably create waves of actors" (ActorSystemSpec.scala:291-296)
//
// Three waves of 50000 top-level actors each, as in the original. The asks
// expire after 20 seconds scaled by the test time factor, as the original's
// `Timeout(20.seconds.dilated)`, and the test waits 5 seconds more, as its
// `timeout.duration + 5.seconds` does (#1621).
#[test]
fn reliably_creates_waves_of_actors() {
  let mut kit = kit(ActorSystemSetup::empty());
  let timeout = Timeout::new(kit.test_kit_settings().dilated(Duration::from_secs(20)));
  let counts = WaveCounts::default();
  let started = Instant::now();
  let waves: Vec<_> = (0..3)
    .map(|_| {
      let counts = counts.clone();
      let props = Props::new(move || Waves { master: None, terminators: HashSet::new(), counts: counts.clone() });
      kit.system_mut().actor_of(props).ask_with_timeout(50_000_i32, timeout)
    })
    .collect();

  // One deadline for all three answers, as the original awaits the sequence once.
  let deadline = started + timeout.duration() + Duration::from_secs(5);
  let answers: Vec<Message> = waves
    .iter()
    .enumerate()
    .map(|(index, wave)| {
      let left = deadline.saturating_duration_since(Instant::now());
      wave.try_await_result(left).unwrap_or_else(|error| {
        panic!(
          "wave {index} did not answer in time after {:?}: {error:?} ({} Terminators created, {} stopped)",
          started.elapsed(),
          counts.created.load(Ordering::SeqCst),
          counts.stopped.load(Ordering::SeqCst),
        )
      })
    })
    .collect();
  assert!(answers.iter().all(|answer| *answer == "done"), "every wave must answer done: {answers:?}");
  kit.system_mut().terminate();
}

/// A cross-thread one-shot latch used by [`SlowDispatcherExecutor`] to wait
/// for [`FastActor`] to finish creating and selecting its child, mirroring
/// `TestLatch` awaited inside `SlowDispatcher.registerForExecution`
/// (`ActorSystemSpec.scala:105-115`).
struct BlockingLatch {
  opened: Mutex<bool>,
  ready: Condvar,
}

impl BlockingLatch {
  fn new() -> Self {
    Self { opened: Mutex::new(false), ready: Condvar::new() }
  }

  fn count_down(&self) {
    let mut opened = self.opened.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    *opened = true;
    self.ready.notify_all();
  }

  fn await_ready(&self, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let mut opened = self.opened.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    while !*opened {
      let remaining = deadline.saturating_duration_since(Instant::now());
      assert!(!remaining.is_zero(), "SlowDispatcher latch timed out after {timeout:?}");
      let (guard, wait_result) =
        self.ready.wait_timeout(opened, remaining).unwrap_or_else(|poisoned| poisoned.into_inner());
      opened = guard;
      assert!(!wait_result.timed_out() || *opened, "SlowDispatcher latch timed out after {timeout:?}");
    }
  }
}

/// The original's `ActorSystemSpec.FastActor` (`ActorSystemSpec.scala:79-89`):
/// during initialization (`pre_start`), creates a child actor, resolves it by
/// full path via `actorSelection` with `Identify`, and opens the latch.
struct FastActor {
  latch: Arc<BlockingLatch>,
  test_actor: ActorRef,
}

impl Actor for FastActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let ref1 = context.actor_of_anonymous(Props::empty());
    context.actor_selection_from_string(&ref1.path().to_string()).tell(Identify::new(ref1), self.test_actor.clone());
    self.latch.count_down();
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Wraps a thread-pool executor to mirror `ActorSystemSpec.SlowDispatcher`
/// (`ActorSystemSpec.scala:91-122`): on the first execution registration, it
/// delegates submission and then blocks until `FastActor` opens the latch.
struct SlowDispatcherExecutor {
  inner: Box<dyn DispatcherExecutor>,
  latch: Arc<BlockingLatch>,
  done_it: Arc<AtomicBool>,
  timeout: Duration,
}

impl DispatcherExecutor for SlowDispatcherExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    let result = self.inner.execute(task);
    if result.is_ok() && !self.done_it.swap(true, Ordering::SeqCst) {
      self.latch.await_ready(self.timeout);
    }
    result
  }

  fn shutdown(&self) {
    self.inner.shutdown();
  }
}

struct SlowDispatcherFactory {
  inner: ThreadPoolExecutorFactory,
  latch: Arc<BlockingLatch>,
  done_it: Arc<AtomicBool>,
  timeout: Duration,
}

impl DispatcherExecutorFactory for SlowDispatcherFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(SlowDispatcherExecutor {
      inner: self.inner.create(name),
      latch: Arc::clone(&self.latch),
      done_it: Arc::clone(&self.done_it),
      timeout: self.timeout,
    })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.inner.create_pinned(name)
  }
}

// Original: "find actors that just have been created" (ActorSystemSpec.scala:298-301)
#[test]
fn finds_actors_that_just_have_been_created() {
  let latch = Arc::new(BlockingLatch::new());
  let done_it = Arc::new(AtomicBool::new(false));
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(1));
  let slow_factory = Arc::new(SlowDispatcherFactory {
    inner: ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")),
    latch: Arc::clone(&latch),
    done_it: Arc::clone(&done_it),
    timeout,
  });
  let default_pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, default_pool, Throughput::new(5))
    .with_executor("slow", slow_factory, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(adaptor::std_dispatcher_prerequisites()).with_setup(dispatchers);
  let mut kit = kit(setup);
  let test_actor = kit.test_actor();
  let props =
    Props::new(move || FastActor { latch: Arc::clone(&latch), test_actor: test_actor.clone() }).with_dispatcher("slow");
  kit.system_mut().actor_of(props);

  let identity: ActorIdentity = kit.expect_msg_type();
  assert!(done_it.load(Ordering::SeqCst), "SlowDispatcher must intercept execution registration");
  assert!(identity.actor_ref().is_some(), "newly created child must be found by actorSelection");
  kit.system_mut().terminate();
}

// Original: "reliable deny creation of actors while shutting down" (ActorSystemSpec.scala:303-329)
#[test]
fn reliably_denies_creation_of_actors_while_shutting_down() {
  let default_pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(4).expect("four threads")));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, default_pool, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(adaptor::std_dispatcher_prerequisites()).with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("default", Arc::new(ChannelBoundary::new()), setup);
  let weak = system.downgrade();
  let time_factor = TestTimeFactor::from_env();
  let schedule_delay = time_factor.dilated(Duration::from_millis(100));
  let yield_sleep = time_factor.dilated(Duration::from_millis(50));
  let max_uptime_secs = time_factor.dilated(Duration::from_secs(10)).as_secs().max(10);

  system
    .scheduler()
    .schedule_once(
      schedule_delay,
      Arc::new(FnSchedulerTask::new(move || {
        drop(weak.terminate());
      })),
      system.execution_context(),
    )
    .expect("schedule_once must accept the shutdown task");

  let mut failing = false;
  let mut created = Vec::new();
  let stopped = Arc::new(AtomicUsize::new(0));
  while !system.when_terminated().is_completed() {
    let stopped_ref = Arc::clone(&stopped);
    match system.try_actor_of(Props::new(move || Terminator { stopped: Arc::clone(&stopped_ref) }), None) {
      | Ok(actor) => {
        assert!(!failing, "once actor creation fails due to shutdown, it must keep failing");
        created.push(actor);
        if created.len() % 1_000 == 0 {
          thread::sleep(yield_sleep);
        }
      },
      | Err(ActorCreationError::IllegalState(_)) => {
        failing = true;
      },
      | Err(other) => {
        panic!("unexpected actor creation error during shutdown: {other:?}");
      },
    }

    assert!(
      failing || system.uptime() < max_uptime_secs,
      "System didn't terminate within {max_uptime_secs} seconds (last created: {:?})",
      created.last()
    );
    assert!(
      !failing || system.uptime() < max_uptime_secs.saturating_mul(2),
      "System stopped accepting actors but did not finish terminating within {} seconds (created: {})",
      max_uptime_secs.saturating_mul(2),
      created.len()
    );
  }

  let still_alive: Vec<_> = created.into_iter().filter(|actor| !actor.is_terminated()).collect();
  assert!(still_alive.is_empty(), "every created actor must be terminated after shutdown: {still_alive:?}");
}

/// The tail of the message Pekko throws for an invalid system name
/// (`ActorSystem.scala:837-840`).
const INVALID_NAME_TAIL: &str = "], must contain only word characters (i.e. [a-zA-Z0-9] plus non-leading '-' or '_')";

/// The number of generated invalid names, more than ScalaCheck's default
/// of 100 successful tries.
const GENERATED_NAMES: usize = 1_000;

/// Whether `name` matches the original's `^[a-zA-Z0-9][a-zA-Z0-9-_]*$`. The
/// Java character classes are ASCII only.
fn is_valid_system_name(name: &str) -> bool {
  let mut chars = name.chars();
  match chars.next() {
    | Some(first) if first.is_ascii_alphanumeric() => chars.all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'),
    | _ => false,
  }
}

fn assert_name_rejected(name: &str) {
  match ActorSystem::try_new(name, Arc::new(ChannelBoundary::new())) {
    | Ok(system) => {
      system.terminate();
      panic!("the invalid name {name:?} was accepted");
    },
    | Err(error) => {
      let _: &InvalidActorSystemNameException = &error;
      assert_eq!(error.name(), name);
      assert_eq!(error.to_string(), format!("invalid ActorSystem name [{name}{INVALID_NAME_TAIL}"));
    },
  }
}

/// A string of up to 16 characters drawn from ASCII letters and digits, the
/// two separators, ASCII punctuation, whitespace, control characters and
/// characters outside ASCII, as ScalaCheck's arbitrary strings mix them.
fn arbitrary_name(random: &mut SplitMix64) -> String {
  const POOLS: [&str; 6] = [
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",
    "-_",
    "!\"#$%&'()*+,./:;<=>?@[\\]^`{|}~",
    " \t\n\r",
    "\u{0}\u{1}\u{1b}\u{7f}",
    "äßéñ漢字ŁΩ€😀١",
  ];
  let length = random.below(17) as usize;
  (0..length)
    .map(|_| {
      let pool: Vec<char> = POOLS[random.below(POOLS.len() as u64) as usize].chars().collect();
      pool[random.below(pool.len() as u64) as usize]
    })
    .collect()
}

// Original: "reject common invalid names" (ActorSystemSpec.scala:138-153)
#[test]
fn rejects_common_invalid_names() {
  for name in [
    "-hallowelt",
    "_hallowelt",
    "hallo welt",
    "hallo*welt",
    "hallo@welt",
    "hallo#welt",
    "hallo$welt",
    "hallo%welt",
    "hallo/welt",
  ] {
    assert_name_rejected(name);
  }
}

// Original: "reject all invalid names" (ActorSystemSpec.scala:155-161)
//
// ScalaCheck's `forAll` over arbitrary strings with `whenever`: a generated
// name that is valid is not a case and is skipped. The seed is fixed so a
// failure names the input that broke it.
#[test]
fn rejects_all_invalid_names() {
  let mut random = SplitMix64::new(0x2010_0155);
  let mut checked = 0;
  while checked < GENERATED_NAMES {
    let name = arbitrary_name(&mut random);
    if is_valid_system_name(&name) {
      continue;
    }
    assert_name_rejected(&name);
    checked += 1;
  }
}

// Original: "allow valid names" (ActorSystemSpec.scala:163-165)
#[test]
fn allows_valid_names() {
  let mut system = ActorSystem::try_new(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_",
    Arc::new(ChannelBoundary::new()),
  )
  .expect("a name of word characters is valid");
  system.close().expect("the system ends");
}

// Original: "close method terminates ActorSystem" (ActorSystemSpec.scala:339-343)
//
// The original's `ActorSystem()` is named `default` (`ActorSystem.scala:262`).
#[test]
fn close_method_terminates_actor_system() {
  let mut system = ActorSystem::new("default", Arc::new(ChannelBoundary::new()));
  system.close().expect("close ends the system");
  assert!(system.when_terminated().is_completed());
}

// Original: "not allow top-level actor creation with custom guardian"
// (ActorSystemSpec.scala:394-411). The original builds `ActorSystemImpl` with
// `guardianProps = Some(Props.empty)`; the port's entry for it is
// `ActorSystem::with_guardian`.
#[test]
fn does_not_allow_top_level_actor_creation_with_custom_guardian() {
  let mut system =
    ActorSystem::with_guardian("custom", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty(), Props::empty());

  let unnamed = system.try_actor_of(Props::empty(), None).expect_err("an unnamed top-level actor is refused");
  assert!(matches!(unnamed, ActorCreationError::UnsupportedOperation(_)), "{unnamed:?}");
  assert!(unnamed.is::<UnsupportedOperationException>());
  let named = system.actor_of_named(Props::empty(), "empty").expect_err("a named top-level actor is refused");
  assert!(matches!(named, ActorCreationError::UnsupportedOperation(_)), "{named:?}");
  assert!(named.is::<UnsupportedOperationException>());

  system.terminate();
  system.run_until_idle();
  assert!(system.is_terminated());
}

/// The original's `pekko.test.java.property.home = "${user.home}"`: a setup
/// the test adds to the system's configuration, holding the home directory
/// of the user running the process.
#[derive(Debug)]
struct JavaPropertyHome {
  #[expect(dead_code, reason = "read only through Debug, which renders the settings")]
  home: String,
}

impl Setup for JavaPropertyHome {}

/// The user the boundary of case 20 names as running the process.
const USER_NAME: &str = "pekko-spec-user";

/// A channel boundary that names [`USER_NAME`] as the user running the
/// process, in place of the JVM's `user.name`, so case 20 does not depend on
/// the environment of the machine that runs it.
struct NamedUserBoundary {
  transport: ChannelBoundary,
}

impl ShardBoundary for NamedUserBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.transport.monotonic_time()
  }

  fn user_name(&self) -> Option<String> {
    Some(String::from(USER_NAME))
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.transport.failure_catcher()
  }

  fn exit_on_fatal_error(&self) {
    self.transport.exit_on_fatal_error();
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.transport.wake_signal()
  }

  fn close(&self) {
    self.transport.close();
  }
}

// Original: "not include username in toString" (ActorSystemSpec.scala:412-428)
//
// The original reads the JVM's `user.name` and `user.home`. The port's system
// learns the user's name from its boundary, so the test runs on a boundary
// that names a fixed user, whose home holds that name.
#[test]
fn does_not_include_username_in_to_string() {
  let user_name = String::from(USER_NAME);
  let user_home = format!("/home/{USER_NAME}");
  let boundary = Arc::new(NamedUserBoundary { transport: ChannelBoundary::new() });
  let setup = ActorSystemSetup::empty().with_setup(JavaPropertyHome { home: user_home.clone() });
  let mut system = ActorSystem::with_setup("config-test-system", boundary, setup);

  let debug_text = system.settings().to_string();
  assert!(!debug_text.contains(&user_name), "the settings name the user: {debug_text}");
  assert!(!debug_text.contains(&user_home), "the settings name the home directory: {debug_text}");
  assert!(debug_text.contains("<username>"), "the settings do not mark the user name: {debug_text}");

  system.close().expect("the system ends");
}
