// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko's `SupervisionSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala`).
//!
//! Each module ports one part of the original: `stubbed` the
//! `StubbedSupervisionSpec`, `supervised_actor` the strategies, nesting and
//! children, `backoff` the backoff, deferred factory and retention cases, and
//! `nesting` the replaced supervisors, logging, other message types and every
//! strategy on a stopped behavior.

mod stubbed {
  //! Ported from Pekko's `StubbedSupervisionSpec` (v2.0.0,
  //! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:118-291`).
  //!
  //! The original throws exceptions; the port fails with `Err(ActorError)`,
  //! which supervision handles the same way in `std` and `no_std`. A supervisor
  //! matches the concrete Rust type of the failure, so where the original
  //! catches `Exc2` with `onFailure[Exc1]` (`Exc2` extends `Exc1`) the port
  //! throws the type the supervisor names.

  use std::{collections::BTreeSet, error::Error, fmt, time::Duration};

  use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
  use fraktor_actor_typed_kernel::{
    actor_ref::ActorRef,
    behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
    internal::supervision::SupervisorSignal,
  };
  use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, TestInbox};

  #[derive(Debug)]
  struct Exc1;

  impl fmt::Display for Exc1 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("exc-1")
    }
  }

  impl Error for Exc1 {}

  #[derive(Debug)]
  struct Exc2;

  impl fmt::Display for Exc2 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("exc-2")
    }
  }

  impl Error for Exc2 {}

  #[derive(Debug)]
  struct Exc3;

  impl fmt::Display for Exc3 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("exc-3")
    }
  }

  impl Error for Exc3 {}

  #[derive(Clone, Debug, PartialEq, Eq)]
  enum Event {
    Pong(i32),
    ReceivedSignal(&'static str),
    State(i32, BTreeSet<String>),
    Started,
  }

  enum Command {
    Ping(i32),
    Throw(ActorError),
    Unwind,
    IncrementState,
    GetState,
  }

  fn signal_name(signal: &Signal) -> &'static str {
    match signal {
      | Signal::PreRestart => "PreRestart",
      | Signal::PostStop => "PostStop",
      | Signal::Terminated(_) => "Terminated",
      | Signal::ChildFailed(_) => "ChildFailed",
      | Signal::MessageAdaptionFailure(_) => "MessageAdaptionFailure",
      | Signal::Supervisor(SupervisorSignal::ResetRestartCount { .. }) => "ResetRestartCount",
      | Signal::Supervisor(SupervisorSignal::ScheduledRestart { .. }) => "ScheduledRestart",
      | Signal::PoisonPill => "PoisonPill",
    }
  }

  fn state(n: i32) -> Event {
    Event::State(n, BTreeSet::new())
  }

  /// `SupervisionSpec.targetBehavior`, without the children and watch commands
  /// the stubbed cases do not send.
  fn target_behavior(monitor: ActorRef<Event>, n: i32) -> Behavior<Command> {
    let on_signal = monitor.clone();
    Behaviors::try_receive_with_signal(
      move |ctx, cmd: Command| match cmd {
        | Command::Ping(i) => {
          monitor.tell(Event::Pong(i));
          Ok(Behaviors::same())
        },
        | Command::IncrementState => Ok(target_behavior(monitor.clone(), n + 1)),
        | Command::GetState => {
          let children = ctx.children().iter().map(|child| child.path().name().to_string()).collect();
          monitor.tell(Event::State(n, children));
          Ok(Behaviors::same())
        },
        | Command::Throw(error) => Err(error),
        | Command::Unwind => panic!("failure that unwinds"),
      },
      move |_ctx, signal| {
        on_signal.tell(Event::ReceivedSignal(signal_name(signal)));
        Ok(Behaviors::same())
      },
    )
  }

  fn throw<E: Error + Send + Sync + 'static>(error: E) -> Command {
    Command::Throw(ActorError::from(error))
  }

  #[test]
  fn a_restarter_stubbed_must_receive_message() {
    let inbox = TestInbox::<Event>::new();
    let behavior =
      Behaviors::supervise(target_behavior(inbox.actor_ref().clone(), 0)).on_failure_any(SupervisorStrategy::restart());
    let mut kit = BehaviorTestKit::new(behavior);
    kit.run(Command::Ping(1));
    assert_eq!(inbox.receive_message(), Event::Pong(1));
  }

  #[test]
  fn a_restarter_stubbed_must_stop_when_no_supervise() {
    let inbox = TestInbox::<Event>::new();
    let mut kit = BehaviorTestKit::new(target_behavior(inbox.actor_ref().clone(), 0));
    let error = kit.try_run(throw(Exc3)).expect_err("an unsupervised failure stops the actor");
    assert!(error.is::<Exc3>());
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PostStop"));
  }

  #[test]
  fn a_restarter_stubbed_must_stop_when_unhandled_exception() {
    let inbox = TestInbox::<Event>::new();
    let behavior = Behaviors::supervise(target_behavior(inbox.actor_ref().clone(), 0))
      .on_failure::<Exc1>(SupervisorStrategy::restart());
    let mut kit = BehaviorTestKit::new(behavior);
    let error = kit.try_run(throw(Exc3)).expect_err("a failure the supervisor does not handle stops the actor");
    assert!(error.is::<Exc3>());
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PostStop"));
  }

  #[test]
  fn a_restarter_stubbed_must_restart_when_handled_exception() {
    let inbox = TestInbox::<Event>::new();
    let behavior = Behaviors::supervise(target_behavior(inbox.actor_ref().clone(), 0))
      .on_failure::<Exc2>(SupervisorStrategy::restart());
    let mut kit = BehaviorTestKit::new(behavior);
    kit.run(Command::IncrementState);
    kit.run(Command::GetState);
    assert_eq!(inbox.receive_message(), state(1));

    kit.run(throw(Exc2));
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PreRestart"));
    kit.run(Command::GetState);
    assert_eq!(inbox.receive_message(), state(0));
  }

  #[test]
  fn a_restarter_stubbed_must_resume_when_handled_exception() {
    let inbox = TestInbox::<Event>::new();
    let behavior = Behaviors::supervise(target_behavior(inbox.actor_ref().clone(), 0))
      .on_failure::<Exc2>(SupervisorStrategy::resume());
    let mut kit = BehaviorTestKit::new(behavior);
    kit.run(Command::IncrementState);
    kit.run(Command::GetState);
    assert_eq!(inbox.receive_message(), state(1));

    kit.run(throw(Exc2));
    kit.run(Command::GetState);
    assert_eq!(inbox.receive_message(), state(1));
  }

  /// `handleWithDifferentExceptions`.
  fn handle_with_different_exceptions(factory: impl FnOnce(ActorRef<Event>) -> Behavior<Command>) {
    let inbox = TestInbox::<Event>::new();
    let mut kit = BehaviorTestKit::new(factory(inbox.actor_ref().clone()));
    kit.run(Command::IncrementState);
    kit.run(Command::GetState);
    assert_eq!(inbox.receive_message(), state(1));

    kit.run(throw(Exc2));
    kit.run(Command::GetState);
    assert_eq!(inbox.receive_message(), state(1), "Exc2 resumes");

    kit.run(throw(Exc3));
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PreRestart"));
    kit.run(Command::GetState);
    assert_eq!(inbox.receive_message(), state(0), "Exc3 restarts");

    let error = kit.try_run(throw(Exc1)).expect_err("Exc1 stops the actor");
    assert!(error.is::<Exc1>());
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PostStop"));
  }

  #[test]
  fn a_restarter_stubbed_must_support_nesting_supervise() {
    handle_with_different_exceptions(|inbox| {
      Behaviors::supervise(
        Behaviors::supervise(target_behavior(inbox, 0)).on_failure::<Exc2>(SupervisorStrategy::resume()),
      )
      .on_failure::<Exc3>(SupervisorStrategy::restart())
    });
  }

  #[test]
  fn a_restarter_stubbed_must_support_flatten_supervise() {
    handle_with_different_exceptions(|inbox| {
      Behaviors::supervise(target_behavior(inbox, 0))
        .on_failure::<Exc2>(SupervisorStrategy::resume())
        .on_failure::<Exc3>(SupervisorStrategy::restart())
    });
  }

  // The catchable panic path complements the fatal-error case (`:216`).
  #[test]
  fn std_stubbed_restart_handles_an_unwinding_panic() {
    let inbox = TestInbox::<Event>::new();
    let behavior =
      Behaviors::supervise(target_behavior(inbox.actor_ref().clone(), 0)).on_failure_any(SupervisorStrategy::restart());
    let mut kit = BehaviorTestKit::new(behavior);

    kit.run(Command::Unwind);
    assert_eq!(inbox.receive_all(), vec![Event::ReceivedSignal("PreRestart")]);
    kit.run(Command::Ping(1));
    inbox.expect_message(Event::Pong(1));
  }

  #[test]
  fn a_restarter_stubbed_must_stop_after_restart_retries_limit() {
    let inbox = TestInbox::<Event>::new();
    let strategy = SupervisorStrategy::restart().with_limit(2, Duration::from_secs(60));
    let behavior = Behaviors::supervise(target_behavior(inbox.actor_ref().clone(), 0)).on_failure::<Exc1>(strategy);
    let mut kit = BehaviorTestKit::new(behavior);
    kit.run(throw(Exc1));
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PreRestart"));
    kit.run(throw(Exc1));
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PreRestart"));
    let error = kit.try_run(throw(Exc1)).expect_err("the third failure exceeds the limit");
    assert!(error.is::<Exc1>());
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PostStop"));
  }

  #[test]
  fn a_restarter_stubbed_must_reset_retry_limit_after_within_time_range() {
    let inbox = TestInbox::<Event>::new();
    let within_time_range = Duration::from_secs(2);
    let strategy = SupervisorStrategy::restart().with_limit(2, within_time_range);
    let behavior = Behaviors::supervise(target_behavior(inbox.actor_ref().clone(), 0)).on_failure::<Exc1>(strategy);
    let mut kit = BehaviorTestKit::new(behavior);
    kit.run(throw(Exc1));
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PreRestart"));
    kit.run(throw(Exc1));
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PreRestart"));
    // The stubbed context's clock moves only when the test advances it, where
    // the original sleeps past the window.
    kit.context_mut().advance_time(within_time_range + Duration::from_millis(100));

    kit.run(throw(Exc1));
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PreRestart"));
    kit.run(throw(Exc1));
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PreRestart"));
    let error = kit.try_run(throw(Exc1)).expect_err("the limit counts again after the window");
    assert!(error.is::<Exc1>());
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PostStop"));
  }

  #[test]
  fn a_restarter_stubbed_must_stop_at_first_exception_when_restart_retries_limit_is_0() {
    let inbox = TestInbox::<Event>::new();
    let strategy = SupervisorStrategy::restart().with_limit(0, Duration::from_secs(60));
    let behavior = Behaviors::supervise(target_behavior(inbox.actor_ref().clone(), 0)).on_failure::<Exc1>(strategy);
    let mut kit = BehaviorTestKit::new(behavior);
    let error = kit.try_run(throw(Exc1)).expect_err("a limit of 0 stops at the first failure");
    assert!(error.is::<Exc1>());
    assert_eq!(inbox.receive_message(), Event::ReceivedSignal("PostStop"));
  }

  #[test]
  fn a_restarter_stubbed_must_create_underlying_deferred_behavior_immediately() {
    let inbox = TestInbox::<Event>::new();
    let monitor = inbox.actor_ref().clone();
    let behavior = Behaviors::supervise(Behaviors::setup(move |_ctx| {
      monitor.tell(Event::Started);
      target_behavior(monitor.clone(), 0)
    }))
    .on_failure::<Exc1>(SupervisorStrategy::restart());
    let _kit = BehaviorTestKit::new(behavior);
    assert_eq!(inbox.receive_message(), Event::Started, "created before the first message");
  }
}

mod supervised_actor {
  //! Ported from Pekko's `SupervisionSpec` (v2.0.0,
  //! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:380-886`):
  //! the supervised actor's strategies, nesting, and the stopping of its
  //! children.
  //!
  //! The original throws exceptions; the port fails with `Err(ActorError)`. A
  //! supervisor matches the concrete Rust type of the failure, so where the
  //! original catches `Exc2` with `onFailure[Exc1]` the port names `Exc2`, and
  //! where an outer `onFailure[Exception]` also covers the inner
  //! `onFailure[RuntimeException]` the outer one is `on_failure_any`.
  //!
  //! The test kit delivers the system's messages on the test thread, so the
  //! original's `CountDownLatch` that holds a child in `PostStop` until the test
  //! releases it is a fixed, dilated sleep, as in `stash_spec.rs`: the parent
  //! still waits for the slow child, and the test checks that it waits.

  use std::{
    collections::BTreeSet,
    convert::Infallible,
    error::Error,
    fmt,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    sync::Arc,
    thread,
    time::Duration,
  };

  use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
  use fraktor_actor_typed_kernel::{
    actor_ref::ActorRef,
    behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  };
  use fraktor_testkit_typed::{
    actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestError, TestKitSettings,
  };

  macro_rules! exception {
    ($name:ident, $text:literal) => {
      #[derive(Debug)]
      struct $name;

      impl fmt::Display for $name {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
          f.write_str($text)
        }
      }

      impl Error for $name {}
    };
  }

  exception!(Exc1, "exc-1");
  exception!(Exc2, "exc-2");
  exception!(Exc3, "exc-3");
  exception!(IoException, "io");
  exception!(IllegalArgumentException, "cat");

  /// How long a slow child takes to stop; the test kit's time factor dilates
  /// it.
  const SLOW_STOP: Duration = Duration::from_millis(300);

  #[derive(Clone, Debug, PartialEq, Eq)]
  enum Event {
    Pong(i32),
    ReceivedSignal(String),
    State(i32, BTreeSet<String>),
  }

  enum Command {
    Ping(i32),
    Throw(ActorError),
    IncrementState,
    GetState,
    CreateChild(Behavior<Command>, String),
    Watch(ActorRef<Infallible>),
    WatchWith(ActorRef<Infallible>, i32),
    GetChild(String, ActorRef<ActorRef<Infallible>>),
  }

  /// `watch_with` compares the notice it registers with an earlier one, as
  /// Pekko compares the messages with `!=`; only `Ping` is a notice here.
  impl PartialEq for Command {
    fn eq(&self, other: &Self) -> bool {
      matches!((self, other), (Self::Ping(a), Self::Ping(b)) if a == b)
    }
  }

  fn signal_event(signal: &Signal) -> Event {
    Event::ReceivedSignal(match signal {
      | Signal::PreRestart => String::from("PreRestart"),
      | Signal::PostStop => String::from("PostStop"),
      | Signal::Terminated(terminated) => format!("Terminated({})", terminated.actor_ref().path()),
      | Signal::ChildFailed(failed) => format!("ChildFailed({})", failed.terminated().actor_ref().path()),
      | Signal::MessageAdaptionFailure(_) => String::from("MessageAdaptionFailure"),
      | Signal::Supervisor(other) => format!("{other:?}"),
      | Signal::PoisonPill => String::from("PoisonPill"),
    })
  }

  fn pre_restart() -> Event {
    Event::ReceivedSignal(String::from("PreRestart"))
  }

  fn post_stop() -> Event {
    Event::ReceivedSignal(String::from("PostStop"))
  }

  fn names(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|name| (*name).to_string()).collect()
  }

  fn throw<E: Error + Send + Sync + 'static>(error: E) -> Command {
    Command::Throw(ActorError::from(error))
  }

  fn dilated(duration: Duration) -> Duration {
    TestKitSettings::new().dilated(duration)
  }

  fn next_name() -> String {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    format!("a-{}", COUNTER.fetch_add(1, Ordering::SeqCst))
  }

  /// `SupervisionSpec.targetBehavior`. `slow_stop` stands for the latch the
  /// original awaits in `PostStop`.
  fn target_behavior(monitor: ActorRef<Event>, n: i32, slow_stop: bool) -> Behavior<Command> {
    let on_signal = monitor.clone();
    Behaviors::try_receive_with_signal(
      move |ctx, cmd: Command| match cmd {
        | Command::Ping(i) => {
          monitor.tell(Event::Pong(i));
          Ok(Behaviors::same())
        },
        | Command::IncrementState => Ok(target_behavior(monitor.clone(), n + 1, slow_stop)),
        | Command::GetState => {
          let children = ctx.children().iter().map(|child| child.path().name().to_string()).collect();
          monitor.tell(Event::State(n, children));
          Ok(Behaviors::same())
        },
        | Command::CreateChild(behavior, name) => {
          ctx.spawn(behavior, &name);
          Ok(Behaviors::same())
        },
        | Command::Watch(other) => {
          ctx.watch(&other);
          Ok(Behaviors::same())
        },
        | Command::WatchWith(other, i) => {
          ctx.watch_with(&other, Command::Ping(i));
          Ok(Behaviors::same())
        },
        | Command::GetChild(name, reply) => {
          if let Some(child) = ctx.child(&name) {
            reply.tell(child);
          }
          Ok(Behaviors::same())
        },
        | Command::Throw(error) => Err(error),
      },
      move |_ctx, signal| {
        if slow_stop && matches!(signal, Signal::PostStop) {
          thread::sleep(dilated(SLOW_STOP));
        }
        on_signal.tell(signal_event(signal));
        Ok(Behaviors::same())
      },
    )
  }

  fn target(probe: &TestProbe<Event>) -> Behavior<Command> {
    target_behavior(probe.actor_ref().clone(), 0, false)
  }

  fn state_children(probe: &TestProbe<Event>) -> BTreeSet<String> {
    match probe.receive_message() {
      | Event::State(_, children) => children,
      | other => panic!("expected a State, got {other:?}"),
    }
  }

  #[test]
  fn a_supervised_actor_must_receive_message() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(Behaviors::supervise(target(&probe)).on_failure_any(SupervisorStrategy::restart()));
    actor.tell(Command::Ping(1));
    probe.expect_message(Event::Pong(1));
  }

  #[test]
  fn a_supervised_actor_must_default_to_stop_when_no_strategy() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(target(&probe));
    LoggingTestKit::error_cause::<Exc3>().expect(kit.system(), || {
      actor.tell(throw(Exc3));
      probe.expect_message(post_stop());
      probe.expect_terminated(&actor);
    });
  }

  #[test]
  fn a_supervised_actor_must_stop_when_strategy_is_stop() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(Behaviors::supervise(target(&probe)).on_failure_any(SupervisorStrategy::stop()));
    LoggingTestKit::error_cause::<Exc3>().expect(kit.system(), || {
      actor.tell(throw(Exc3));
      probe.expect_message(post_stop());
      probe.expect_terminated(&actor);
    });
  }

  #[test]
  fn a_supervised_actor_must_stop_when_strategy_is_stop_exception_in_setup() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let failed_setup = Behaviors::try_setup::<Command, _>(|_ctx| Err(ActorError::from(Exc3)));
    let behavior = Behaviors::supervise(failed_setup).on_failure_any(SupervisorStrategy::stop());
    LoggingTestKit::error_cause::<Exc3>().expect(kit.system(), || {
      kit.spawn(behavior);
    });
  }

  /// `throwIOExceptionThenIllegalArgumentException`.
  fn throw_io_exception_then_illegal_argument_exception(
    factory: impl FnOnce(ActorRef<Event>) -> Behavior<Command>,
    second_signal: Event,
  ) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(factory(probe.actor_ref().clone()));

    LoggingTestKit::error_cause::<IoException>().expect(kit.system(), || {
      actor.tell(throw(IoException));
      probe.expect_message(pre_restart());
    });
    actor.tell(Command::Ping(1));
    probe.expect_message(Event::Pong(1));

    LoggingTestKit::error_cause::<IllegalArgumentException>().expect(kit.system(), || {
      actor.tell(throw(IllegalArgumentException));
      probe.expect_message(second_signal.clone());
    });

    if second_signal == pre_restart() {
      actor.tell(Command::Ping(2));
      probe.expect_message(Event::Pong(2));
    }
  }

  #[test]
  fn a_supervised_actor_must_support_nesting_exceptions_with_different_strategies() {
    throw_io_exception_then_illegal_argument_exception(
      |probe| {
        Behaviors::supervise(
          Behaviors::supervise(target_behavior(probe, 0, false))
            .on_failure::<IllegalArgumentException>(SupervisorStrategy::stop()),
        )
        .on_failure_any(SupervisorStrategy::restart())
      },
      post_stop(),
    );
  }

  #[test]
  fn a_supervised_actor_must_support_flattening_exceptions_with_different_strategies() {
    throw_io_exception_then_illegal_argument_exception(
      |probe| {
        Behaviors::supervise(target_behavior(probe, 0, false))
          .on_failure::<IllegalArgumentException>(SupervisorStrategy::stop())
          .on_failure_any(SupervisorStrategy::restart())
      },
      post_stop(),
    );
  }

  fn short_backoff() -> SupervisorStrategy {
    SupervisorStrategy::restart_with_backoff(
      dilated(Duration::from_millis(10)),
      dilated(Duration::from_millis(10)),
      0.0,
    )
    .into()
  }

  #[test]
  fn a_supervised_actor_must_support_nesting_exceptions_with_outer_restart_and_inner_backoff_strategies() {
    throw_io_exception_then_illegal_argument_exception(
      |probe| {
        Behaviors::supervise(
          Behaviors::supervise(target_behavior(probe, 0, false))
            .on_failure::<IllegalArgumentException>(short_backoff()),
        )
        .on_failure::<IoException>(SupervisorStrategy::restart())
      },
      pre_restart(),
    );
  }

  #[test]
  fn a_supervised_actor_must_support_flattening_exceptions_with_outer_restart_and_inner_backoff_strategies() {
    throw_io_exception_then_illegal_argument_exception(
      |probe| {
        Behaviors::supervise(target_behavior(probe, 0, false))
          .on_failure::<IllegalArgumentException>(short_backoff())
          .on_failure::<IoException>(SupervisorStrategy::restart())
      },
      pre_restart(),
    );
  }

  #[test]
  fn a_supervised_actor_must_support_nesting_exceptions_with_inner_restart_and_outer_backoff_strategies() {
    throw_io_exception_then_illegal_argument_exception(
      |probe| {
        Behaviors::supervise(
          Behaviors::supervise(target_behavior(probe, 0, false))
            .on_failure::<IllegalArgumentException>(SupervisorStrategy::restart()),
        )
        .on_failure::<IoException>(short_backoff())
      },
      pre_restart(),
    );
  }

  #[test]
  fn a_supervised_actor_must_support_flattening_exceptions_with_inner_restart_and_outer_backoff_strategies() {
    throw_io_exception_then_illegal_argument_exception(
      |probe| {
        Behaviors::supervise(target_behavior(probe, 0, false))
          .on_failure::<IllegalArgumentException>(SupervisorStrategy::restart())
          .on_failure::<IoException>(short_backoff())
      },
      pre_restart(),
    );
  }

  #[test]
  fn a_supervised_actor_must_stop_when_not_supervised() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(target(&probe));
    LoggingTestKit::error_cause::<Exc3>().expect(kit.system(), || {
      actor.tell(throw(Exc3));
      probe.expect_message(post_stop());
    });
  }

  #[test]
  fn a_supervised_actor_must_stop_when_unhandled_exception() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(Behaviors::supervise(target(&probe)).on_failure::<Exc1>(SupervisorStrategy::restart()));
    LoggingTestKit::error_cause::<Exc3>().expect(kit.system(), || {
      actor.tell(throw(Exc3));
      probe.expect_message(post_stop());
    });
  }

  #[test]
  fn a_supervised_actor_must_restart_when_handled_exception() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(Behaviors::supervise(target(&probe)).on_failure::<Exc2>(SupervisorStrategy::restart()));
    actor.tell(Command::IncrementState);
    actor.tell(Command::GetState);
    probe.expect_message(Event::State(1, BTreeSet::new()));

    LoggingTestKit::error_cause::<Exc2>().expect(kit.system(), || {
      actor.tell(throw(Exc2));
      probe.expect_message(pre_restart());
    });
    actor.tell(Command::GetState);
    probe.expect_message(Event::State(0, BTreeSet::new()));
  }

  #[test]
  fn a_supervised_actor_must_stop_when_restart_limit_is_hit() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let reset_timeout = dilated(Duration::from_millis(500));
    let actor = kit.spawn(
      Behaviors::supervise(target(&probe))
        .on_failure::<Exc2>(SupervisorStrategy::restart().with_limit(2, reset_timeout)),
    );
    actor.tell(Command::IncrementState);
    actor.tell(Command::GetState);
    probe.expect_message(Event::State(1, BTreeSet::new()));

    LoggingTestKit::error_cause::<Exc2>().with_occurrences(3).expect(kit.system(), || {
      actor.tell(throw(Exc2));
      probe.expect_message(pre_restart());
      actor.tell(throw(Exc2));
      probe.expect_message(pre_restart());
      actor.tell(throw(Exc2));
      probe.expect_message(post_stop());
    });

    probe.expect_terminated(&actor);
  }

  #[test]
  fn a_supervised_actor_must_reset_fixed_limit_after_timeout() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let reset_timeout = dilated(Duration::from_millis(500));
    let actor = kit.spawn(
      Behaviors::supervise(target(&probe))
        .on_failure::<Exc2>(SupervisorStrategy::restart().with_limit(2, reset_timeout)),
    );
    actor.tell(Command::IncrementState);
    actor.tell(Command::GetState);
    probe.expect_message(Event::State(1, BTreeSet::new()));

    LoggingTestKit::error_cause::<Exc2>().with_occurrences(3).expect(kit.system(), || {
      actor.tell(throw(Exc2));
      probe.expect_message(pre_restart());
      actor.tell(throw(Exc2));
      probe.expect_message(pre_restart());

      probe.expect_no_message_within(reset_timeout + dilated(Duration::from_millis(50)));

      actor.tell(throw(Exc2));
      probe.expect_message(pre_restart());
    });
    actor.tell(Command::GetState);
    probe.expect_message(Event::State(0, BTreeSet::new()));
  }

  /// `testStopChildren`.
  fn test_stop_children(strategy: SupervisorStrategy) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let parent_probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(Behaviors::supervise(target(&parent_probe)).on_failure::<Exc1>(strategy));

    let another_probe = kit.create_test_probe::<String>();
    actor.tell(Command::Watch(another_probe.actor_ref().to_nothing()));

    let child_probe = kit.create_test_probe::<Event>();
    let child1_name = next_name();
    let child2_name = next_name();
    actor.tell(Command::CreateChild(target_behavior(child_probe.actor_ref().clone(), 0, true), child1_name.clone()));
    actor.tell(Command::CreateChild(target_behavior(child_probe.actor_ref().clone(), 0, true), child2_name.clone()));
    actor.tell(Command::GetState);
    assert_eq!(state_children(&parent_probe), names(&[&child1_name, &child2_name]));

    LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      actor.tell(throw(Exc1));
      parent_probe.expect_message(pre_restart());
      actor.tell(Command::GetState);
      another_probe.stop();
    });

    // The children are still stopping, so GetState waits in the stash.
    parent_probe.expect_no_message();

    child_probe.expect_message(post_stop());
    child_probe.expect_message(post_stop());
    assert_eq!(state_children(&parent_probe), BTreeSet::new());
    // The Terminated of another_probe waited in the stash for the new behavior.
    parent_probe.expect_message(Event::ReceivedSignal(format!("Terminated({})", another_probe.actor_ref().path())));
  }

  #[test]
  fn a_supervised_actor_must_stop_children_when_restarting() {
    test_stop_children(SupervisorStrategy::restart().into());
  }

  #[test]
  fn a_supervised_actor_must_stop_children_when_backoff() {
    test_stop_children(short_backoff());
  }

  #[test]
  fn a_supervised_actor_must_successfully_restart_after_stopping_watch_with_d_children() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let parent_probe = kit.create_test_probe::<Event>();
    let actor =
      kit.spawn(Behaviors::supervise(target(&parent_probe)).on_failure::<Exc1>(SupervisorStrategy::restart()));

    let another_probe = kit.create_test_probe::<String>();
    actor.tell(Command::WatchWith(another_probe.actor_ref().to_nothing(), 0));

    let child_probe = kit.create_test_probe::<Event>();
    let child_name = next_name();
    actor.tell(Command::CreateChild(target_behavior(child_probe.actor_ref().clone(), 0, true), child_name.clone()));
    actor.tell(Command::GetState);
    assert_eq!(state_children(&parent_probe), names(&[&child_name]));
    let child_ref_probe = kit.create_test_probe::<ActorRef<Infallible>>();
    actor.tell(Command::GetChild(child_name, child_ref_probe.actor_ref().clone()));
    let child = child_ref_probe.receive_message();

    actor.tell(Command::WatchWith(child, 1));

    LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      actor.tell(throw(Exc1));
      parent_probe.expect_message(pre_restart());
      actor.tell(Command::GetState);
      another_probe.stop();
    });

    // The child is still stopping, so GetState waits in the stash.
    parent_probe.expect_no_message();

    child_probe.expect_message(post_stop());
    assert_eq!(state_children(&parent_probe), BTreeSet::new());
    // Stopping another_probe sends the Ping(0) registered with watch_with.
    parent_probe.expect_message(Event::Pong(0));
    // The restart revoked the watch_with of the child in favor of watch, so its
    // stop sends no Ping(1).
    parent_probe.expect_no_message();
  }

  /// `testNotStopChildren`.
  fn test_not_stop_children(strategy: SupervisorStrategy) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let parent_probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(Behaviors::supervise(target(&parent_probe)).on_failure::<Exc1>(strategy));

    let child_probe = kit.create_test_probe::<Event>();
    let child_name = next_name();
    actor.tell(Command::CreateChild(target_behavior(child_probe.actor_ref().clone(), 0, false), child_name.clone()));
    actor.tell(Command::GetState);
    assert!(state_children(&parent_probe).contains(&child_name));

    LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      actor.tell(throw(Exc1));
      parent_probe.expect_message(pre_restart());
      actor.tell(Command::GetState);
    });
    assert!(state_children(&parent_probe).contains(&child_name));
    child_probe.expect_no_message();
  }

  #[test]
  fn a_supervised_actor_must_optionally_not_stop_children_when_restarting() {
    test_not_stop_children(SupervisorStrategy::restart().with_stop_children(false).into());
  }

  #[test]
  fn a_supervised_actor_must_optionally_not_stop_children_when_backoff() {
    test_not_stop_children(
      SupervisorStrategy::restart_with_backoff(
        dilated(Duration::from_millis(10)),
        dilated(Duration::from_millis(10)),
        0.0,
      )
      .with_stop_children(false)
      .into(),
    );
  }

  /// `testStopChildrenWhenExceptionFromUnstash`.
  fn test_stop_children_when_exception_from_unstash(strategy: SupervisorStrategy) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let parent_probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(Behaviors::supervise(target(&parent_probe)).on_failure::<Exc1>(strategy));

    let child_probe = kit.create_test_probe::<Event>();
    let child1_name = next_name();
    actor.tell(Command::CreateChild(target_behavior(child_probe.actor_ref().clone(), 0, true), child1_name.clone()));
    actor.tell(Command::GetState);
    assert_eq!(state_children(&parent_probe), names(&[&child1_name]));

    let child2_name = next_name();

    LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      actor.tell(throw(Exc1));
      parent_probe.expect_message(pre_restart());
      actor.tell(Command::GetState);
      actor.tell(Command::CreateChild(target_behavior(child_probe.actor_ref().clone(), 0, false), child2_name.clone()));
      actor.tell(Command::GetState);
      actor.tell(throw(Exc1));
    });

    LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      child_probe.expect_message(post_stop());
      assert_eq!(state_children(&parent_probe), BTreeSet::new());
      assert_eq!(state_children(&parent_probe), names(&[&child2_name]));
      // The stashed Throw restarts the actor again, which stops child2.
      child_probe.expect_message(post_stop());
    });

    parent_probe.expect_message(pre_restart());
    actor.tell(Command::GetState);
    assert_eq!(state_children(&parent_probe), BTreeSet::new());
  }

  #[test]
  fn a_supervised_actor_must_stop_children_when_restarting_second_time_during_unstash() {
    test_stop_children_when_exception_from_unstash(SupervisorStrategy::restart().into());
  }

  #[test]
  fn a_supervised_actor_must_stop_children_when_backoff_second_time_during_unstash() {
    test_stop_children_when_exception_from_unstash(short_backoff());
  }

  /// The setup of `testStopChildrenWhenExceptionFromFirstSetup` and
  /// `testStopChildrenWhenExceptionFromLaterSetup`: it spawns child1, and while
  /// `throw_from_setup` holds also a slow child2, then fails.
  fn setup_spawning_children(
    parent: ActorRef<Event>,
    child1: ActorRef<Event>,
    child2: ActorRef<Event>,
    throw_from_setup: Arc<AtomicBool>,
  ) -> Behavior<Command> {
    Behaviors::try_setup(move |ctx| {
      ctx.spawn(target_behavior(child1.clone(), 0, true), "child1");
      if throw_from_setup.load(Ordering::SeqCst) {
        // child2 stops slowly, so the restarts cannot use up the limit before
        // the test clears throw_from_setup.
        ctx.spawn(target_behavior(child2.clone(), 0, true), "child2");
        return Err(ActorError::from(TestError::new("exc from setup")));
      }
      Ok(target_behavior(parent.clone(), 0, false))
    })
  }

  /// `testStopChildrenWhenExceptionFromFirstSetup`.
  fn test_stop_children_when_exception_from_first_setup(strategy: SupervisorStrategy) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let parent_probe = kit.create_test_probe::<Event>();
    let child1_probe = kit.create_test_probe::<Event>();
    let child2_probe = kit.create_test_probe::<Event>();
    let throw_from_setup = Arc::new(AtomicBool::new(true));
    let behavior = Behaviors::supervise(setup_spawning_children(
      parent_probe.actor_ref().clone(),
      child1_probe.actor_ref().clone(),
      child2_probe.actor_ref().clone(),
      Arc::clone(&throw_from_setup),
    ))
    .on_failure::<TestError>(strategy);

    LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
      let actor = kit.spawn(behavior);
      child1_probe.expect_message(post_stop());
      throw_from_setup.store(false, Ordering::SeqCst);
      child2_probe.expect_message(post_stop());

      actor.tell(Command::GetState);
      assert_eq!(state_children(&parent_probe), names(&["child1"]));
    });
  }

  #[test]
  fn a_supervised_actor_must_stop_children_when_restart_with_limit_from_exception_in_first_setup() {
    test_stop_children_when_exception_from_first_setup(
      SupervisorStrategy::restart().with_limit(10, dilated(Duration::from_secs(1))).into(),
    );
  }

  #[test]
  fn a_supervised_actor_must_stop_children_when_backoff_from_exception_in_first_setup() {
    test_stop_children_when_exception_from_first_setup(short_backoff());
  }

  /// `testStopChildrenWhenExceptionFromLaterSetup`.
  fn test_stop_children_when_exception_from_later_setup(strategy: SupervisorStrategy) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let parent_probe = kit.create_test_probe::<Event>();
    let child1_probe = kit.create_test_probe::<Event>();
    let child2_probe = kit.create_test_probe::<Event>();
    let throw_from_setup = Arc::new(AtomicBool::new(false));
    let behavior = Behaviors::supervise(setup_spawning_children(
      parent_probe.actor_ref().clone(),
      child1_probe.actor_ref().clone(),
      child2_probe.actor_ref().clone(),
      Arc::clone(&throw_from_setup),
    ))
    .on_failure_any(strategy);

    let actor = kit.spawn(behavior);
    actor.tell(Command::GetState);
    assert_eq!(state_children(&parent_probe), names(&["child1"]));

    throw_from_setup.store(true, Ordering::SeqCst);

    LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      actor.tell(throw(Exc1));
      parent_probe.expect_message(pre_restart());
    });

    LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
      child1_probe.expect_message(post_stop());
      child1_probe.expect_message(post_stop());
      throw_from_setup.store(false, Ordering::SeqCst);
      child2_probe.expect_message(post_stop());
    });

    actor.tell(Command::GetState);
    assert_eq!(state_children(&parent_probe), names(&["child1"]));
  }

  #[test]
  fn a_supervised_actor_must_stop_children_when_restart_with_limit_from_exception_in_later_setup() {
    test_stop_children_when_exception_from_later_setup(
      SupervisorStrategy::restart().with_limit(10, dilated(Duration::from_secs(1))).into(),
    );
  }

  #[test]
  fn a_supervised_actor_must_stop_children_when_backoff_from_exception_in_later_setup() {
    test_stop_children_when_exception_from_later_setup(short_backoff());
  }

  #[test]
  fn a_supervised_actor_must_resume_when_handled_exception() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(Behaviors::supervise(target(&probe)).on_failure::<Exc2>(SupervisorStrategy::resume()));
    actor.tell(Command::IncrementState);
    actor.tell(Command::GetState);
    probe.expect_message(Event::State(1, BTreeSet::new()));

    LoggingTestKit::error_cause::<Exc2>().expect(kit.system(), || {
      actor.tell(throw(Exc2));
      actor.tell(Command::GetState);
      probe.expect_message(Event::State(1, BTreeSet::new()));
    });
  }

  #[test]
  fn a_supervised_actor_must_support_nesting_to_handle_different_exceptions() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(
      Behaviors::supervise(target(&probe))
        .on_failure::<Exc2>(SupervisorStrategy::resume())
        .on_failure::<Exc3>(SupervisorStrategy::restart()),
    );
    actor.tell(Command::IncrementState);
    actor.tell(Command::GetState);
    probe.expect_message(Event::State(1, BTreeSet::new()));

    LoggingTestKit::error_cause::<Exc2>().expect(kit.system(), || {
      actor.tell(throw(Exc2));
      probe.expect_no_message();
      actor.tell(Command::GetState);
      probe.expect_message(Event::State(1, BTreeSet::new()));
    });

    LoggingTestKit::error_cause::<Exc3>().expect(kit.system(), || {
      actor.tell(throw(Exc3));
      probe.expect_message(pre_restart());
      actor.tell(Command::GetState);
      probe.expect_message(Event::State(0, BTreeSet::new()));
    });

    LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      actor.tell(throw(Exc1));
      probe.expect_message(post_stop());
    });
  }
}

mod backoff {
  //! Ported from Pekko's `SupervisionSpec` (v2.0.0,
  //! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:888-1248`):
  //! `restartWithBackoff`, the failures of a deferred factory, and the messages
  //! a restarting supervisor keeps.
  //!
  //! The original throws exceptions; the port fails with `Err(ActorError)`. A
  //! supervisor matches the concrete Rust type of the failure, so where the
  //! original's `onFailure[Exception]` covers every failure the port uses
  //! `on_failure_any`.
  //!
  //! The test kit delivers the system's messages on the test thread, so a child
  //! the original holds in `PostStop` on a `CountDownLatch` sleeps for a fixed,
  //! dilated time instead, as in `stash_spec.rs`. The original's `slowRestart`
  //! latch only gives its dispatcher threads time to stash the messages sent
  //! during the restart; here every message is in the mailbox before the
  //! failure is handled, so the port leaves that latch, and the check that
  //! nothing arrives while it holds, out.
  //!
  //! `handle reset backoff count for more than one ... restartWithBackoff`
  //! (`SupervisionSpec.scala:1063`, `:1072`) expect the inner behavior to
  //! receive the `ResetRestartCount` signal no supervisor owns. fraktor delivers
  //! it as `Signal::Supervisor`, so the port checks that the behavior receives
  //! it and that the actor keeps running.

  use std::{
    collections::BTreeSet,
    error::Error,
    fmt,
    sync::{
      atomic::{AtomicBool, AtomicUsize, Ordering},
      Arc,
    },
    thread,
    time::{Duration, Instant},
  };

  use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
  use fraktor_actor_typed_kernel::{
    actor_ref::ActorRef,
    behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
    eventstream::Dropped,
    internal::supervision::SupervisorSignal,
  };
  use fraktor_testkit_typed::{
    actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestError, TestKitSettings,
  };

  /// The name the kernel gives the failure of an actor's creation.
  const ACTOR_INITIALIZATION_EXCEPTION: &str = "ActorInitializationException";

  /// The reason a restarting supervisor gives for a message its full stash
  /// drops.
  const STASH_IS_FULL: &str = "Stash is full in [RestartSupervisor]";

  /// How long a slow child takes to stop; the test kit's time factor dilates
  /// it.
  const SLOW_STOP: Duration = Duration::from_millis(300);

  #[derive(Debug)]
  struct Exc1;

  impl fmt::Display for Exc1 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("exc-1")
    }
  }

  impl Error for Exc1 {}

  #[derive(Debug)]
  struct Exc3;

  impl fmt::Display for Exc3 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("exc-3")
    }
  }

  impl Error for Exc3 {}

  #[derive(Debug)]
  struct IllegalArgumentException;

  impl fmt::Display for IllegalArgumentException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("illegal argument")
    }
  }

  impl Error for IllegalArgumentException {}

  #[derive(Clone, Debug, PartialEq, Eq)]
  enum Event {
    Pong(i32),
    ReceivedSignal(&'static str),
    State(i32, BTreeSet<String>),
    Started,
    StartFailed,
  }

  enum Command {
    Ping(i32),
    Throw(ActorError),
    IncrementState,
    GetState,
    CreateChild(Behavior<Command>, String),
  }

  fn signal_name(signal: &Signal) -> &'static str {
    match signal {
      | Signal::PreRestart => "PreRestart",
      | Signal::PostStop => "PostStop",
      | Signal::Terminated(_) => "Terminated",
      | Signal::ChildFailed(_) => "ChildFailed",
      | Signal::MessageAdaptionFailure(_) => "MessageAdaptionFailure",
      | Signal::Supervisor(SupervisorSignal::ResetRestartCount { .. }) => "ResetRestartCount",
      | Signal::Supervisor(SupervisorSignal::ScheduledRestart { .. }) => "ScheduledRestart",
      | Signal::PoisonPill => "PoisonPill",
    }
  }

  fn pre_restart() -> Event {
    Event::ReceivedSignal("PreRestart")
  }

  fn post_stop() -> Event {
    Event::ReceivedSignal("PostStop")
  }

  fn state(n: i32) -> Event {
    Event::State(n, BTreeSet::new())
  }

  fn throw<E: Error + Send + Sync + 'static>(error: E) -> Command {
    Command::Throw(ActorError::from(error))
  }

  fn dilated(duration: Duration) -> Duration {
    TestKitSettings::new().dilated(duration)
  }

  /// `SupervisionSpec.targetBehavior`. While `slow_stops` is above zero, a
  /// `PostStop` takes it down by one and sleeps, standing for the latch the
  /// original awaits.
  fn target_behavior(monitor: ActorRef<Event>, n: i32, slow_stops: Arc<AtomicUsize>) -> Behavior<Command> {
    let on_signal = monitor.clone();
    let signal_slow_stops = Arc::clone(&slow_stops);
    Behaviors::try_receive_with_signal(
      move |ctx, cmd: Command| match cmd {
        | Command::Ping(i) => {
          monitor.tell(Event::Pong(i));
          Ok(Behaviors::same())
        },
        | Command::IncrementState => Ok(target_behavior(monitor.clone(), n + 1, Arc::clone(&slow_stops))),
        | Command::GetState => {
          let children = ctx.children().iter().map(|child| child.path().name().to_string()).collect();
          monitor.tell(Event::State(n, children));
          Ok(Behaviors::same())
        },
        | Command::CreateChild(behavior, name) => {
          ctx.spawn(behavior, &name);
          Ok(Behaviors::same())
        },
        | Command::Throw(error) => Err(error),
      },
      move |_ctx, signal| {
        if matches!(signal, Signal::PostStop)
          && signal_slow_stops.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok()
        {
          thread::sleep(dilated(SLOW_STOP));
        }
        on_signal.tell(Event::ReceivedSignal(signal_name(signal)));
        Ok(Behaviors::same())
      },
    )
  }

  fn target(probe: &TestProbe<Event>) -> Behavior<Command> {
    target_behavior(probe.actor_ref().clone(), 0, Arc::new(AtomicUsize::new(0)))
  }

  /// `targetBehavior` behind a setup that reports `Started` to `started`.
  fn started_target(started: &TestProbe<Event>, probe: &TestProbe<Event>) -> Behavior<Command> {
    let started = started.actor_ref().clone();
    let monitor = probe.actor_ref().clone();
    Behaviors::setup(move |_ctx| {
      started.tell(Event::Started);
      target_behavior(monitor.clone(), 0, Arc::new(AtomicUsize::new(0)))
    })
  }

  /// Expects `dropped` to report that `actor` dropped `Ping(n)` with a full
  /// stash.
  fn expect_dropped_ping(dropped: &TestProbe<Dropped>, actor: &ActorRef<Command>, n: i32) {
    let event = dropped.receive_message();
    assert_eq!(event.with_message(|cmd: &Command| matches!(cmd, Command::Ping(i) if *i == n)), Some(true));
    assert_eq!(event.reason(), STASH_IS_FULL);
    assert_eq!(Some(event.recipient().clone()), actor.classic_ref());
  }

  #[test]
  fn a_supervised_actor_must_publish_dropped_messages_while_backing_off_and_stash_is_full() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let dropped = kit.create_dropped_message_probe();
    let probe = kit.create_test_probe::<Event>();
    let started = kit.create_test_probe::<Event>();
    let min_backoff = dilated(Duration::from_secs(1));
    let strategy = SupervisorStrategy::restart_with_backoff(min_backoff, min_backoff, 0.0).with_stash_capacity(2);
    let actor = kit.spawn(Behaviors::supervise(started_target(&started, &probe)).on_failure_any(strategy));
    LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      started.expect_message(Event::Started);
      actor.tell(throw(Exc1));
      probe.expect_message(pre_restart());
    });

    actor.tell(Command::Ping(1));
    actor.tell(Command::Ping(2));
    actor.tell(Command::Ping(3));
    actor.tell(Command::Ping(4));
    probe.expect_message(Event::Pong(1));
    probe.expect_message(Event::Pong(2));
    expect_dropped_ping(&dropped, &actor, 3);
    expect_dropped_ping(&dropped, &actor, 4);
  }

  #[test]
  fn a_supervised_actor_must_restart_after_exponential_backoff() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let dropped = kit.create_dropped_message_probe();
    let probe = kit.create_test_probe::<Event>();
    let started = kit.create_test_probe::<Event>();
    let min_backoff = dilated(Duration::from_secs(1));
    let margin = dilated(Duration::from_millis(100));
    let strategy = SupervisorStrategy::restart_with_backoff(min_backoff, dilated(Duration::from_secs(10)), 0.0)
      .with_reset_backoff_after(dilated(Duration::from_secs(10)))
      .with_stash_capacity(0);
    let actor = kit.spawn(Behaviors::supervise(started_target(&started, &probe)).on_failure_any(strategy));

    // The backoff starts between the message that throws and the end of the closure. That takes a
    // while where the first stack trace of a process is written, since the default logger runs on
    // this thread as well. So the bounds of the restart are both moved by `spent`.
    let spent = LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      started.expect_message(Event::Started);
      actor.tell(Command::IncrementState);
      let thrown_at = Instant::now();
      actor.tell(throw(Exc1));
      probe.expect_message(pre_restart());
      // Dropped while backing off: the stash holds nothing.
      actor.tell(Command::Ping(1));
      expect_dropped_ping(&dropped, &actor, 1);
      thrown_at.elapsed()
    });

    // The restart comes after the backoff, and not later than the margin.
    started.expect_no_message_within((min_backoff - margin).saturating_sub(spent));
    // `expect_message_within` dilates the duration itself.
    started.expect_message_within(Duration::from_millis(200) + spent, Event::Started);
    probe.expect_no_message_within(margin);
    actor.tell(Command::GetState);
    probe.expect_message(state(0));

    let spent = LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      actor.tell(Command::IncrementState);
      let thrown_at = Instant::now();
      actor.tell(throw(Exc1));
      probe.expect_message(pre_restart());
      actor.tell(Command::Ping(2));
      expect_dropped_ping(&dropped, &actor, 2);
      thrown_at.elapsed()
    });

    started.expect_no_message_within((min_backoff * 2 - margin).saturating_sub(spent));
    // `expect_message_within` dilates the duration itself.
    started.expect_message_within(Duration::from_millis(200) + spent, Event::Started);
    probe.expect_no_message_within(margin);
    actor.tell(Command::GetState);
    probe.expect_message(state(0));
  }

  #[test]
  fn a_supervised_actor_must_fail_if_reaching_maximum_number_of_restarts_with_backoff() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let started = kit.create_test_probe::<Event>();
    let strategy = SupervisorStrategy::restart_with_backoff(
      dilated(Duration::from_millis(200)),
      dilated(Duration::from_secs(10)),
      0.0,
    )
    .with_max_restarts(2)
    .with_reset_backoff_after(dilated(Duration::from_secs(10)));

    let already_started = Arc::new(AtomicBool::new(false));
    let started_ref = started.actor_ref().clone();
    let behavior = Behaviors::supervise(Behaviors::try_setup(move |_ctx| {
      if already_started.load(Ordering::SeqCst) {
        return Err(ActorError::from(TestError::new("failure to restart")));
      }
      already_started.store(true, Ordering::SeqCst);
      started_ref.tell(Event::Started);
      Ok(Behaviors::try_receive_message(|cmd: Command| match cmd {
        | Command::Throw(error) => Err(error),
        | _ => Ok(Behaviors::unhandled()),
      }))
    }))
    .on_failure_any(strategy);
    let actor = kit.spawn(behavior);

    LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      LoggingTestKit::error_cause::<TestError>().with_occurrences(2).expect(kit.system(), || {
        started.expect_message(Event::Started);
        actor.tell(throw(Exc1));
        probe.expect_terminated_within(&actor, Duration::from_secs(3));
      });
    });
  }

  #[test]
  fn a_supervised_actor_must_reset_exponential_backoff_count_after_reset_timeout() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let dropped = kit.create_dropped_message_probe();
    let probe = kit.create_test_probe::<Event>();
    let min_backoff = dilated(Duration::from_secs(1));
    let margin = dilated(Duration::from_millis(100));
    let reset_backoff_after = dilated(Duration::from_millis(100));
    let strategy = SupervisorStrategy::restart_with_backoff(min_backoff, dilated(Duration::from_secs(10)), 0.0)
      .with_reset_backoff_after(reset_backoff_after)
      .with_stash_capacity(0);
    let actor = kit.spawn(Behaviors::supervise(target(&probe)).on_failure::<Exc1>(strategy));

    LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      actor.tell(Command::IncrementState);
      actor.tell(throw(Exc1));
      probe.expect_message(pre_restart());
      actor.tell(Command::Ping(1));
      expect_dropped_ping(&dropped, &actor, 1);
    });

    probe.expect_no_message_within(min_backoff + margin);
    actor.tell(Command::GetState);
    probe.expect_message(state(0));

    LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      probe.expect_no_message_within(reset_backoff_after + margin);
      actor.tell(Command::IncrementState);
      actor.tell(throw(Exc1));
      probe.expect_message(pre_restart());
      actor.tell(Command::Ping(2));
      expect_dropped_ping(&dropped, &actor, 2);
    });

    // The count was reset, so the restart comes after min_backoff again.
    probe.expect_no_message_within(min_backoff + margin);
    actor.tell(Command::GetState);
    probe.expect_message(state(0));
  }

  /// `throwExc1ThenExc2` (issue akka#31461).
  fn throw_exc1_then_exc3(factory: impl FnOnce(ActorRef<Event>) -> Behavior<Command>) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(factory(probe.actor_ref().clone()));

    actor.tell(Command::IncrementState);
    actor.tell(throw(Exc1));
    probe.expect_message(pre_restart());
    actor.tell(Command::GetState);
    probe.expect_message(state(0));

    actor.tell(Command::IncrementState);
    actor.tell(throw(Exc3));
    probe.expect_message(pre_restart());
    actor.tell(Command::GetState);
    probe.expect_message(state(0));

    // No supervisor owns the ResetRestartCount the replaced inner supervisor
    // scheduled, so it reaches the behavior as a signal, which is fine.
    probe.expect_message(Event::ReceivedSignal("ResetRestartCount"));
    probe.expect_no_message();

    actor.tell(Command::IncrementState);
    actor.tell(Command::GetState);
    probe.expect_message(state(1));
  }

  fn short_backoff_resetting_after(reset_backoff_after: Duration) -> SupervisorStrategy {
    SupervisorStrategy::restart_with_backoff(dilated(Duration::from_millis(20)), dilated(Duration::from_secs(10)), 0.0)
      .with_reset_backoff_after(dilated(reset_backoff_after))
      .into()
  }

  #[test]
  fn a_supervised_actor_must_handle_reset_backoff_count_for_more_than_one_nested_restart_with_backoff() {
    throw_exc1_then_exc3(|probe| {
      Behaviors::supervise(
        Behaviors::supervise(target_behavior(probe, 0, Arc::new(AtomicUsize::new(0))))
          .on_failure::<Exc1>(short_backoff_resetting_after(Duration::from_millis(900))),
      )
      .on_failure::<Exc3>(short_backoff_resetting_after(Duration::from_millis(1100)))
    });
  }

  #[test]
  fn a_supervised_actor_must_handle_reset_backoff_count_for_more_than_one_flatten_restart_with_backoff() {
    throw_exc1_then_exc3(|probe| {
      Behaviors::supervise(target_behavior(probe, 0, Arc::new(AtomicUsize::new(0))))
        .on_failure::<Exc1>(short_backoff_resetting_after(Duration::from_millis(900)))
        .on_failure::<Exc3>(short_backoff_resetting_after(Duration::from_millis(1100)))
    });
  }

  #[test]
  fn a_supervised_actor_must_create_underlying_deferred_behavior_immediately() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let behavior = Behaviors::supervise(started_target(&probe, &probe)).on_failure_any(SupervisorStrategy::restart());
    probe.expect_no_message();
    kit.spawn(behavior);
    probe.expect_message(Event::Started);
  }

  /// `FailingDeferredTestSetup`: the factory fails its first `fail_count`
  /// times.
  fn failing_deferred(probe: &TestProbe<Event>, fail_count: usize, strategy: SupervisorStrategy) -> Behavior<Command> {
    let probe = probe.actor_ref().clone();
    let fail_counter = Arc::new(AtomicUsize::new(0));
    Behaviors::supervise(Behaviors::try_setup(move |_ctx| {
      let count = fail_counter.fetch_add(1, Ordering::SeqCst);
      if count < fail_count {
        probe.tell(Event::StartFailed);
        return Err(ActorError::from(TestError::new(format!("construction {count} failed"))));
      }
      probe.tell(Event::Started);
      Ok(Behaviors::empty())
    }))
    .on_failure::<TestError>(strategy)
  }

  /// `FailingUnhandledTestSetup`: the factory always fails with a failure the
  /// supervisor does not handle.
  fn failing_unhandled(probe: &TestProbe<Event>, strategy: SupervisorStrategy) -> Behavior<Command> {
    let probe = probe.actor_ref().clone();
    Behaviors::supervise(Behaviors::try_setup(move |_ctx| {
      probe.tell(Event::StartFailed);
      Err(ActorError::from(TestError::new("construction failed")))
    }))
    .on_failure::<IllegalArgumentException>(strategy)
  }

  #[test]
  fn a_supervised_actor_must_fail_instead_of_restart_when_deferred_factory_throws() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let behavior = failing_deferred(&probe, 1, SupervisorStrategy::restart().into());
    LoggingTestKit::error_cause_named(ACTOR_INITIALIZATION_EXCEPTION).expect(kit.system(), || {
      kit.spawn(behavior);
    });
  }

  #[test]
  fn a_supervised_actor_must_fail_to_restart_when_deferred_factory_throws_unhandled() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let behavior = failing_unhandled(&probe, SupervisorStrategy::restart().into());
    LoggingTestKit::error_cause_named(ACTOR_INITIALIZATION_EXCEPTION).expect(kit.system(), || {
      kit.spawn(behavior);
    });
  }

  #[test]
  fn a_supervised_actor_must_fail_to_resume_when_deferred_factory_throws() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let behavior = failing_deferred(&probe, 1, SupervisorStrategy::resume());
    LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
      LoggingTestKit::error_cause_named(ACTOR_INITIALIZATION_EXCEPTION).expect(kit.system(), || {
        kit.spawn(behavior);
      });
    });
  }

  #[test]
  fn a_supervised_actor_must_default_reset_backoff_after_to_average_of_min_and_max_backoff() {
    let strategy = SupervisorStrategy::restart_with_backoff(Duration::from_millis(100), Duration::from_secs(1), 0.0);
    assert_eq!(strategy.reset_backoff_after(), (Duration::from_millis(100) + Duration::from_secs(1)) / 2);
  }

  #[test]
  fn a_supervised_actor_must_restart_with_exponential_backoff_when_deferred_factory_throws() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let behavior = failing_deferred(
      &probe,
      1,
      SupervisorStrategy::restart_with_backoff(dilated(Duration::from_millis(100)), Duration::from_secs(1), 0.0).into(),
    );
    LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
      kit.spawn(behavior);

      probe.expect_message(Event::StartFailed);
      // The first start failed, so the restart comes after a delay. Half the
      // 100 ms backoff, so the wait does not race with the restart.
      probe.expect_no_message_within(dilated(Duration::from_millis(50)));
      probe.expect_message(Event::Started);
    });
  }

  #[test]
  fn a_supervised_actor_must_fail_instead_of_restart_with_exponential_backoff_when_deferred_factory_throws_unhandled() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let behavior = failing_unhandled(
      &probe,
      SupervisorStrategy::restart_with_backoff(dilated(Duration::from_millis(100)), Duration::from_secs(1), 0.0).into(),
    );
    LoggingTestKit::error_cause_named(ACTOR_INITIALIZATION_EXCEPTION).expect(kit.system(), || {
      kit.spawn(behavior);
      probe.expect_message(Event::StartFailed);
    });
  }

  #[test]
  fn a_supervised_actor_must_restart_with_limit_when_deferred_factory_throws() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let behavior =
      failing_deferred(&probe, 1, SupervisorStrategy::restart().with_limit(3, dilated(Duration::from_secs(1))).into());
    LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
      kit.spawn(behavior);

      probe.expect_message(Event::StartFailed);
      probe.expect_message(Event::Started);
    });
  }

  #[test]
  fn a_supervised_actor_must_fail_after_more_than_limit_in_restart_with_limit_when_deferred_factory_throws() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let behavior =
      failing_deferred(&probe, 20, SupervisorStrategy::restart().with_limit(2, dilated(Duration::from_secs(1))).into());
    LoggingTestKit::error_cause_named(ACTOR_INITIALIZATION_EXCEPTION).expect(kit.system(), || {
      LoggingTestKit::error_cause::<TestError>().with_occurrences(2).expect(kit.system(), || {
        kit.spawn(behavior);

        // The initial setup, then two restarts before the supervisor gives up.
        probe.expect_message(Event::StartFailed);
        probe.expect_message(Event::StartFailed);
        probe.expect_message(Event::StartFailed);
        probe.expect_no_message_within(dilated(Duration::from_millis(100)));
      });
    });
  }

  #[test]
  fn a_supervised_actor_must_fail_instead_of_restart_with_limit_when_deferred_factory_throws_unhandled() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let behavior =
      failing_unhandled(&probe, SupervisorStrategy::restart().with_limit(3, dilated(Duration::from_secs(1))).into());
    LoggingTestKit::error_cause_named(ACTOR_INITIALIZATION_EXCEPTION).expect(kit.system(), || {
      kit.spawn(behavior);
      probe.expect_message(Event::StartFailed);
    });
  }

  #[test]
  fn a_supervised_actor_must_fail_when_exception_from_abstract_behavior_constructor() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let monitor = probe.actor_ref().clone();
    let fail_counter = Arc::new(AtomicUsize::new(0));
    // FailingConstructorTestSetup(failCount = 1): the constructor of the
    // AbstractBehavior reports Started, then fails.
    let behavior = Behaviors::supervise(Behaviors::try_setup(move |_ctx| {
      monitor.tell(Event::Started);
      if fail_counter.fetch_add(1, Ordering::SeqCst) < 1 {
        return Err(ActorError::from(TestError::new("simulated exc from constructor")));
      }
      Ok(target_behavior(monitor.clone(), 0, Arc::new(AtomicUsize::new(0))))
    }))
    .on_failure_any(SupervisorStrategy::restart());

    LoggingTestKit::error_cause_named(ACTOR_INITIALIZATION_EXCEPTION).expect(kit.system(), || {
      kit.spawn(behavior);
      probe.expect_message(Event::Started);
    });
  }

  /// `testMessageRetentionWhenMultipleException`.
  fn test_message_retention_when_multiple_exception(strategy: SupervisorStrategy) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(Behaviors::supervise(target(&probe)).on_failure::<Exc1>(strategy));

    let child_probe = kit.create_test_probe::<Event>();
    let child_name = String::from("child");
    actor.tell(Command::CreateChild(
      target_behavior(child_probe.actor_ref().clone(), 0, Arc::new(AtomicUsize::new(1))),
      child_name.clone(),
    ));
    actor.tell(Command::GetState);
    probe.expect_message(Event::State(0, [child_name].into_iter().collect()));

    actor.tell(throw(Exc1));
    actor.tell(throw(Exc1));
    actor.tell(Command::Ping(1));
    actor.tell(Command::Ping(2));
    probe.expect_message(pre_restart());
    // The second failure waited in the stash for the slow child to stop.
    probe.expect_message(pre_restart());
    probe.expect_message(Event::Pong(1));
    probe.expect_message(Event::Pong(2));
  }

  #[test]
  fn a_supervised_actor_must_ensure_unhandled_message_retention_during_unstash_exception_when_restart() {
    test_message_retention_when_multiple_exception(SupervisorStrategy::restart().with_stash_capacity(4).into());
  }

  #[test]
  fn a_supervised_actor_must_ensure_unhandled_message_retention_during_unstash_exception_when_backoff() {
    test_message_retention_when_multiple_exception(
      SupervisorStrategy::restart_with_backoff(
        dilated(Duration::from_millis(10)),
        dilated(Duration::from_millis(10)),
        0.0,
      )
      .with_stash_capacity(4)
      .into(),
    );
  }

  /// `FailingConstructorTestSetupWithChild(failCount = 2, slowStopCount = 1)`
  /// and its `testMessageRetentionWhenStartException`.
  fn test_message_retention_when_start_exception(strategy: SupervisorStrategy) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let monitor = probe.actor_ref().clone();
    let fail_counter = Arc::new(AtomicUsize::new(0));
    let slow_stops = Arc::new(AtomicUsize::new(1));
    let child_names = Arc::new(AtomicUsize::new(0));
    let behavior = Behaviors::supervise(Behaviors::try_setup(move |ctx| {
      monitor.tell(Event::Started);
      let name = format!("child-{}", child_names.fetch_add(1, Ordering::SeqCst));
      ctx.spawn(target_behavior(monitor.clone(), 0, Arc::clone(&slow_stops)), &name);
      if fail_counter.fetch_add(1, Ordering::SeqCst) < 2 {
        return Err(ActorError::from(TestError::new("simulated exc from constructor")));
      }
      let monitor = monitor.clone();
      Ok(Behaviors::receive_message(move |cmd: Command| {
        if let Command::Ping(i) = cmd {
          monitor.tell(Event::Pong(i));
        }
        Behaviors::same()
      }))
    }))
    .on_failure_any(strategy);
    let actor = kit.spawn(behavior);
    probe.expect_message(Event::Started);
    actor.tell(Command::Ping(1));
    actor.tell(Command::Ping(2));
    probe.expect_message(post_stop());
    probe.expect_message(Event::Started);
    probe.expect_message(post_stop());
    probe.expect_message(Event::Started);
    // No message is lost.
    probe.expect_message(Event::Pong(1));
    probe.expect_message(Event::Pong(2));
  }

  #[test]
  fn a_supervised_actor_must_ensure_stash_message_retention_on_start_exception_when_restart() {
    test_message_retention_when_start_exception(
      SupervisorStrategy::restart().with_stash_capacity(4).with_limit(4, dilated(Duration::from_secs(10))).into(),
    );
  }

  #[test]
  fn a_supervised_actor_must_ensure_stash_message_retention_on_start_exception_when_backoff() {
    test_message_retention_when_start_exception(
      SupervisorStrategy::restart_with_backoff(
        dilated(Duration::from_millis(10)),
        dilated(Duration::from_millis(10)),
        0.0,
      )
      .with_stash_capacity(4)
      .into(),
    );
  }
}

mod nesting {
  //! Ported from Pekko's `SupervisionSpec` (v2.0.0,
  //! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:1250-1702`):
  //! nested and replaced supervisors, `DeathPactException`, the supervisor's
  //! log levels, failures of other message types and of message adapters, and
  //! every strategy on a stopped behavior.
  //!
  //! The original throws exceptions; the port fails with `Err(ActorError)`. A
  //! supervisor matches the concrete Rust type of the failure, so where the
  //! original's `onFailure[Exception]` or `onFailure[RuntimeException]` covers
  //! every failure the port uses `on_failure_any`.
  //!
  //! `replace supervision when new returned behavior catches same exception`
  //! and its variant nested in other behaviors (`SupervisionSpec.scala:1277`,
  //! `:1316`) count the supervisor frames of a JVM stack trace to show that the
  //! duplicate supervisors were removed. The port keeps the rest of each case,
  //! that the innermost supervisor resumes the failure, and has no frame count.
  //!
  //! `apply supervision to adapter function` (`:1582`) pipes a future that
  //! fails, `Future { throw .. }` of the original, as a future that is ready
  //! with the failure; the function that maps its result in the actor
  //! rethrows it.

  use std::{
    any::Any,
    error::Error,
    fmt, future,
    panic::panic_any,
    sync::{
      atomic::{AtomicBool, AtomicUsize, Ordering},
      Arc,
    },
    time::Duration,
  };

  use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
  use fraktor_actor_typed_kernel::{
    actor_ref::ActorRef,
    behavior::{
      Behavior, BehaviorInterceptor, Behaviors, DeathPactError, ExtensibleBehavior, PartialReceive, ReceiveTarget,
      Signal, SupervisorStrategy,
    },
    context::{ActorContext, PipedFailure},
    internal::supervision::SupervisorSignal,
    logging::LogLevel,
  };
  use fraktor_testkit_typed::{
    actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, TestError, TestKitSettings,
  };

  #[derive(Debug)]
  struct Exc1;

  impl fmt::Display for Exc1 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("exc-1")
    }
  }

  impl Error for Exc1 {}

  #[derive(Debug)]
  struct IllegalArgumentException;

  impl fmt::Display for IllegalArgumentException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("illegal argument")
    }
  }

  impl Error for IllegalArgumentException {}

  #[derive(Clone, Debug, PartialEq, Eq)]
  enum Event {
    Pong(i32),
    ReceivedSignal(&'static str),
    Started,
  }

  enum Command {
    Ping(i32),
    Throw(ActorError),
  }

  fn signal_name(signal: &Signal) -> &'static str {
    match signal {
      | Signal::PreRestart => "PreRestart",
      | Signal::PostStop => "PostStop",
      | Signal::Terminated(_) => "Terminated",
      | Signal::ChildFailed(_) => "ChildFailed",
      | Signal::MessageAdaptionFailure(_) => "MessageAdaptionFailure",
      | Signal::Supervisor(SupervisorSignal::ResetRestartCount { .. }) => "ResetRestartCount",
      | Signal::Supervisor(SupervisorSignal::ScheduledRestart { .. }) => "ScheduledRestart",
      | Signal::PoisonPill => "PoisonPill",
    }
  }

  fn pre_restart() -> Event {
    Event::ReceivedSignal("PreRestart")
  }

  fn dilated(duration: Duration) -> Duration {
    TestKitSettings::new().dilated(duration)
  }

  fn boom() -> ActorError {
    ActorError::from(TestError::new("boom indeed"))
  }

  /// `SupervisionSpec.targetBehavior`, with the commands these cases send.
  fn target_behavior(monitor: ActorRef<Event>) -> Behavior<Command> {
    let on_signal = monitor.clone();
    Behaviors::try_receive_with_signal(
      move |_ctx, cmd: Command| match cmd {
        | Command::Ping(i) => {
          monitor.tell(Event::Pong(i));
          Ok(Behaviors::same())
        },
        | Command::Throw(error) => Err(error),
      },
      move |_ctx, signal| {
        on_signal.tell(Event::ReceivedSignal(signal_name(signal)));
        Ok(Behaviors::same())
      },
    )
  }

  fn restart_with_limit() -> SupervisorStrategy {
    SupervisorStrategy::restart().with_limit(3, dilated(Duration::from_secs(1))).into()
  }

  #[test]
  fn a_supervised_actor_must_work_with_nested_supervisions_and_defers() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let started = probe.actor_ref().clone();
    let behavior = Behaviors::supervise(Behaviors::setup(move |_ctx| {
      let started = started.clone();
      Behaviors::supervise(Behaviors::setup(move |_ctx| {
        started.tell(Event::Started);
        Behaviors::empty::<String>()
      }))
      .on_failure::<TestError>(restart_with_limit())
    }))
    .on_failure_any(restart_with_limit());

    kit.spawn(behavior);
    probe.expect_message(Event::Started);
  }

  #[test]
  fn a_supervised_actor_must_work_with_flatten_supervisions_and_defers() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let started = probe.actor_ref().clone();
    let behavior = Behaviors::supervise(Behaviors::setup(move |_ctx| {
      started.tell(Event::Started);
      Behaviors::empty::<String>()
    }))
    .on_failure::<TestError>(restart_with_limit())
    .on_failure_any(restart_with_limit());

    kit.spawn(behavior);
    probe.expect_message(Event::Started);
  }

  /// The behavior the "switch" of the replace-supervision cases returns: it
  /// fails on "boom" and answers "ping".
  fn boom_or_pong(probe: ActorRef<String>) -> Behavior<String> {
    Behaviors::try_receive_message(move |msg: String| match msg.as_str() {
      | "boom" => Err(boom()),
      | "ping" => {
        probe.tell(String::from("pong"));
        Ok(Behaviors::same())
      },
      | _ => Ok(Behaviors::unhandled()),
    })
  }

  #[test]
  fn a_supervised_actor_must_replace_supervision_when_new_returned_behavior_catches_same_exception() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<String>();
    let switched = probe.actor_ref().clone();
    let behavior = Behaviors::supervise(Behaviors::try_receive_message(move |msg: String| match msg.as_str() {
      | "boom" => Err(boom()),
      | "switch" => Ok(
        Behaviors::supervise(
          Behaviors::supervise(
            Behaviors::supervise(
              Behaviors::supervise(
                Behaviors::supervise(boom_or_pong(switched.clone()))
                  .on_failure::<TestError>(SupervisorStrategy::resume()),
              )
              .on_failure::<TestError>(SupervisorStrategy::restart_with_backoff(
                Duration::from_secs(1),
                Duration::from_secs(10),
                23.0,
              )),
            )
            .on_failure::<TestError>(SupervisorStrategy::restart().with_limit(23, Duration::from_secs(10))),
          )
          .on_failure::<IllegalArgumentException>(SupervisorStrategy::restart()),
        )
        .on_failure::<TestError>(SupervisorStrategy::restart()),
      ),
      | _ => Ok(Behaviors::unhandled()),
    }))
    .on_failure::<TestError>(SupervisorStrategy::stop());

    let actor = kit.spawn(behavior);
    actor.tell(String::from("switch"));
    actor.tell(String::from("ping"));
    probe.expect_message(String::from("pong"));
    LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
      // The innermost supervisor resumes; the replaced ones would have stopped
      // or restarted the actor.
      actor.tell(String::from("boom"));
    });
    actor.tell(String::from("ping"));
    probe.expect_message(String::from("pong"));
  }

  /// An interceptor that hands every message on, which the original needs to
  /// put an `intercept` between the supervisors.
  struct WhateverInterceptor;

  impl BehaviorInterceptor<String> for WhateverInterceptor {
    fn around_receive(
      &self,
      ctx: &mut dyn ActorContext<String>,
      message: String,
      target: &ReceiveTarget<'_, String>,
    ) -> Result<PartialReceive<String>, ActorError> {
      target.apply(ctx, message)
    }
  }

  #[test]
  fn a_supervised_actor_must_replace_supervision_when_new_returned_behavior_catches_same_exception_nested_in_other_behaviors(
  ) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let pong = kit.create_test_probe::<String>();
    let switched = pong.actor_ref().clone();
    let behavior = Behaviors::supervise(Behaviors::try_receive_message(move |msg: String| match msg.as_str() {
      | "boom" => Err(boom()),
      | "switch" => {
        let switched = switched.clone();
        Ok(
          Behaviors::supervise(Behaviors::setup(move |_ctx| {
            Behaviors::supervise(Behaviors::intercept(
              || WhateverInterceptor,
              Behaviors::supervise(boom_or_pong(switched.clone()))
                .on_failure::<TestError>(SupervisorStrategy::resume()),
            ))
            .on_failure::<IllegalArgumentException>(
              SupervisorStrategy::restart().with_limit(23, Duration::from_secs(10)),
            )
          }))
          .on_failure::<TestError>(SupervisorStrategy::restart()),
        )
      },
      | _ => Ok(Behaviors::unhandled()),
    }))
    .on_failure::<TestError>(SupervisorStrategy::stop());

    let actor = kit.spawn(behavior);
    actor.tell(String::from("switch"));
    actor.tell(String::from("ping"));
    pong.expect_message(String::from("pong"));
    LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
      actor.tell(String::from("boom"));
    });
    actor.tell(String::from("ping"));
    pong.expect_message(String::from("pong"));
  }

  #[test]
  fn a_supervised_actor_must_replace_backoff_supervision_duplicate_when_behavior_is_created_in_a_setup() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<String>();
    let reply = probe.actor_ref().clone();
    let restart_count = Arc::new(AtomicUsize::new(0));
    let behavior = Behaviors::supervise(Behaviors::setup(move |_ctx| {
      let reply = reply.clone();
      if restart_count.fetch_add(1, Ordering::SeqCst) == 0 {
        reply.tell(String::from("started 1"));
        Behaviors::try_receive_message(move |msg: String| match msg.as_str() {
          | "boom" => {
            reply.tell(String::from("crashing 1"));
            Err(boom())
          },
          | "ping" => {
            reply.tell(String::from("pong 1"));
            Ok(Behaviors::same())
          },
          | _ => Ok(Behaviors::unhandled()),
        })
      } else {
        reply.tell(String::from("started 2"));
        Behaviors::supervise(Behaviors::try_receive_message(move |msg: String| match msg.as_str() {
          | "boom" => {
            reply.tell(String::from("crashing 2"));
            Err(boom())
          },
          | "ping" => {
            reply.tell(String::from("pong 2"));
            Ok(Behaviors::same())
          },
          | _ => Ok(Behaviors::unhandled()),
        }))
        .on_failure::<TestError>(SupervisorStrategy::resume())
      }
    }))
    .on_failure_any(SupervisorStrategy::restart_with_backoff(
      dilated(Duration::from_millis(100)),
      dilated(Duration::from_secs(1)),
      0.0,
    ));

    let actor = kit.spawn(behavior);
    probe.expect_message(String::from("started 1"));
    actor.tell(String::from("ping"));
    probe.expect_message(String::from("pong 1"));
    LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
      actor.tell(String::from("boom"));
      probe.expect_message(String::from("crashing 1"));
      actor.tell(String::from("ping"));
      // Half the 100 ms backoff: the restart cannot have started yet. The
      // original waits the whole backoff, which races with the restart.
      probe.expect_no_message_within(dilated(Duration::from_millis(50)));
    });
    probe.expect_message(String::from("started 2"));
    // From the "ping" that waited in the stash.
    probe.expect_message(String::from("pong 2"));
    actor.tell(String::from("ping"));
    probe.expect_message(String::from("pong 2"));
    LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
      // The resuming supervisor has replaced the backoff one.
      actor.tell(String::from("boom"));
      probe.expect_message(String::from("crashing 2"));
    });
    actor.tell(String::from("ping"));
    probe.expect_message(String::from("pong 2"));
  }

  #[derive(Debug)]
  enum PactEvent {
    Child(ActorRef<String>),
    Pong,
  }

  #[test]
  fn a_supervised_actor_must_be_able_to_recover_from_a_death_pact_exception() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<PactEvent>();
    let reply = probe.actor_ref().clone();
    let actor = kit.spawn(
      Behaviors::supervise(Behaviors::setup(move |ctx| {
        let child_reply = reply.clone();
        let child = ctx.spawn_anonymous(Behaviors::receive(move |ctx, msg: String| {
          assert_eq!(msg, "boom", "Unexpected: {msg}");
          child_reply.tell(PactEvent::Child(ctx.self_ref()));
          Behaviors::stopped()
        }));
        ctx.watch(&child);

        let reply = reply.clone();
        Behaviors::receive_message(move |msg: String| {
          match msg.as_str() {
            | "boom" => child.tell(String::from("boom")),
            | "ping" => reply.tell(PactEvent::Pong),
            | _ => return Behaviors::unhandled(),
          }
          Behaviors::same()
        })
      }))
      .on_failure::<DeathPactError>(SupervisorStrategy::restart()),
    );

    LoggingTestKit::error_cause::<DeathPactError>().expect(kit.system(), || {
      actor.tell(String::from("boom"));
      let PactEvent::Child(child) = probe.receive_message() else { panic!("expected the child") };
      probe.expect_terminated_within(&child, Duration::from_secs(3));
    });
    actor.tell(String::from("ping"));
    assert!(matches!(probe.receive_message(), PactEvent::Pong));
  }

  #[test]
  fn a_supervised_actor_must_log_exceptions_when_logging_is_enabled_and_provided_log_level_matches() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let actor = kit.spawn(
      Behaviors::supervise(target_behavior(probe.actor_ref().clone()))
        .on_failure::<Exc1>(SupervisorStrategy::restart().with_logging_enabled(true).with_log_level(LogLevel::Info)),
    );
    LoggingTestKit::info("exc-1").expect(kit.system(), || {
      actor.tell(Command::Throw(ActorError::from(Exc1)));
      probe.expect_message(pre_restart());
    });
  }

  #[test]
  fn a_supervised_actor_must_do_not_log_exceptions_when_logging_is_enabled_and_provided_log_level_does_not_match() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let actor =
      kit
        .spawn(Behaviors::supervise(target_behavior(probe.actor_ref().clone())).on_failure::<Exc1>(
          SupervisorStrategy::restart().with_logging_enabled(true).with_log_level(LogLevel::Debug),
        ));
    let source = actor.path().to_string();
    LoggingTestKit::info("exc-1").with_source(&source).with_occurrences(0).expect(kit.system(), || {
      actor.tell(Command::Throw(ActorError::from(Exc1)));
      probe.expect_message(pre_restart());
    });
  }

  #[test]
  fn a_supervised_actor_must_log_at_critical_level_after_specified_restart_with_backoff_attempts() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let reset_backoff_after = dilated(Duration::from_secs(2));
    let actor = kit.spawn(
      Behaviors::supervise(target_behavior(probe.actor_ref().clone())).on_failure::<Exc1>(
        SupervisorStrategy::restart_with_backoff(Duration::from_millis(1), Duration::from_millis(1), 0.0)
          .with_reset_backoff_after(reset_backoff_after)
          .with_log_level(LogLevel::Info)
          .with_critical_log_level(LogLevel::Error, 3),
      ),
    );
    let fail = || {
      actor.tell(Command::Throw(ActorError::from(Exc1)));
      probe.expect_message(pre_restart());
    };
    LoggingTestKit::info("exc-1").with_occurrences(3).expect(kit.system(), || {
      fail();
      fail();
      fail();
    });
    LoggingTestKit::error("exc-1").with_occurrences(2).expect(kit.system(), || {
      fail();
      fail();
    });

    // The backoff count resets after reset_backoff_after.
    probe.expect_no_message_within(reset_backoff_after + dilated(Duration::from_millis(100)));
    LoggingTestKit::info("exc-1").expect(kit.system(), fail);
  }

  /// `Behaviors.receiveMessage[Any]` narrowed to `Command`: an interceptor hands
  /// each `Command` on as `Any`.
  struct CommandToAny;

  impl BehaviorInterceptor<Command, Box<dyn Any + Send>> for CommandToAny {
    fn around_receive(
      &self,
      ctx: &mut dyn ActorContext<Command>,
      message: Command,
      target: &ReceiveTarget<'_, Box<dyn Any + Send>>,
    ) -> Result<PartialReceive<Box<dyn Any + Send>>, ActorError> {
      target.apply(ctx, Box::new(message))
    }
  }

  #[test]
  fn a_supervised_actor_must_handle_exceptions_from_different_message_type() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<Event>();
    let on_message = probe.actor_ref().clone();
    let on_signal = probe.actor_ref().clone();
    let inner = Behaviors::try_receive_with_signal(
      move |_ctx, msg: Box<dyn Any + Send>| match msg.downcast::<Command>() {
        | Ok(cmd) => match *cmd {
          | Command::Ping(n) => {
            on_message.tell(Event::Pong(n));
            Ok(Behaviors::same())
          },
          | Command::Throw(error) => Err(error),
        },
        | Err(_) => Err(ActorError::from(Exc1)),
      },
      move |_ctx, signal| {
        if matches!(signal, Signal::PreRestart) {
          on_signal.tell(pre_restart());
        }
        Ok(Behaviors::same())
      },
    );
    let narrowed = Behaviors::intercept(|| CommandToAny, inner);

    let actor = kit.spawn(Behaviors::supervise(narrowed).on_failure::<Exc1>(SupervisorStrategy::restart()));
    actor.tell(Command::Ping(1));
    probe.expect_message(Event::Pong(1));

    LoggingTestKit::error_cause::<Exc1>().expect(kit.system(), || {
      actor.unsafe_upcast::<String>().tell(String::from("boom"));
      probe.expect_message(pre_restart());
    });
    actor.tell(Command::Ping(2));
    probe.expect_message(Event::Pong(2));
  }

  // For `:1534`, keep the counter in the instance that setup builds on each restart.
  #[test]
  fn a_supervised_extensible_behavior_gets_fresh_state_from_setup_on_restart() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<usize>();
    let reply_to = probe.actor_ref().clone();
    let counter = Behaviors::setup(move |_| {
      Behavior::from_extensible(Arc::new(ExtensibleCounter { count: AtomicUsize::new(0), reply_to: reply_to.clone() }))
    });
    let actor = kit.spawn(Behaviors::supervise(counter).on_failure::<TestError>(SupervisorStrategy::restart()));

    actor.tell(CounterCommand::Increment);
    actor.tell(CounterCommand::Read);
    probe.expect_message(1);

    actor.tell(CounterCommand::Fail);
    actor.tell(CounterCommand::Read);
    probe.expect_message(0);
  }

  enum CounterCommand {
    Increment,
    Read,
    Fail,
  }

  struct ExtensibleCounter {
    count: AtomicUsize,
    reply_to: ActorRef<usize>,
  }

  impl ExtensibleBehavior<CounterCommand> for ExtensibleCounter {
    fn receive(
      &self,
      _ctx: &mut dyn ActorContext<CounterCommand>,
      message: CounterCommand,
    ) -> Result<Behavior<CounterCommand>, ActorError> {
      match message {
        | CounterCommand::Increment => {
          self.count.fetch_add(1, Ordering::Relaxed);
        },
        | CounterCommand::Read => self.reply_to.tell(self.count.load(Ordering::Relaxed)),
        | CounterCommand::Fail => return Err(boom()),
      }
      Ok(Behaviors::same())
    }

    fn receive_signal(
      &self,
      _ctx: &mut dyn ActorContext<CounterCommand>,
      _signal: &Signal,
    ) -> Result<Behavior<CounterCommand>, ActorError> {
      Ok(Behaviors::unhandled())
    }
  }

  // The compile-fail examples on `Behaviors::setup` cover borrowing the context.
  // For `:1557`, the same factory can send each actor's own reference.
  #[test]
  fn a_reused_setup_gets_the_context_of_each_actor() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<ActorRef<()>>();
    let recipient = probe.actor_ref().clone();
    let factory = Behaviors::setup(move |context| {
      recipient.tell(context.self_ref());
      Behaviors::empty()
    });

    let first = kit.spawn(factory.clone());
    let second = kit.spawn(factory);
    assert_ne!(first, second);
    probe.expect_message(first);
    probe.expect_message(second);
  }

  #[test]
  fn a_supervised_actor_must_apply_supervision_to_adapter_function() {
    let kit = ActorTestKit::new("SupervisionSpec");
    let probe = kit.create_test_probe::<String>();
    let reply = probe.actor_ref().clone();
    let actor = kit.spawn(
      Behaviors::supervise(Behaviors::setup(move |_ctx| {
        reply.tell(String::from("Starting"));
        let on_message = reply.clone();
        let on_signal = reply.clone();
        Behaviors::receive_with_signal(
          move |ctx, msg: String| {
            if msg == "future-boom" {
              let future = future::ready(Err::<String, _>(TestError::new("thrown in adapter")));
              ctx.pipe_to_self(future, |result| match result {
                | Ok(msg) => msg,
                | Err(PipedFailure::Failed(exception)) => panic_any(exception),
                | Err(PipedFailure::Panicked(exception)) => panic_any(exception),
              });
            } else {
              on_message.tell(msg);
            }
            Behaviors::same()
          },
          move |_ctx, signal| {
            if matches!(signal, Signal::PreRestart) {
              on_signal.tell(String::from("PreRestart"));
            }
            Behaviors::unhandled()
          },
        )
      }))
      .on_failure::<TestError>(SupervisorStrategy::restart()),
    );

    probe.expect_message(String::from("Starting"));
    actor.tell(String::from("future-boom"));
    probe.expect_message(String::from("PreRestart"));
    probe.expect_message(String::from("Starting"));
    actor.tell(String::from("message"));
    probe.expect_message(String::from("message"));
  }

  /// `adaptedMessageFailure`.
  fn adapted_message_failure(supervision: impl FnOnce(Behavior<String>) -> Behavior<String>) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let signal_probe = kit.create_test_probe::<String>();
    let on_signal = signal_probe.actor_ref().clone();
    let behavior = Behaviors::try_receive_with_signal(
      |ctx, msg: String| match msg.as_str() {
        | "adapt-fail" => {
          let adapter = ctx.message_adapter(|_: String| String::from("throw-test-exception"));
          adapter.tell(String::from("throw-test-exception"));
          Ok(Behaviors::same())
        },
        | "throw-test-exception" => Err(ActorError::from(TestError::new("boom"))),
        | _ => Ok(Behaviors::unhandled()),
      },
      move |_ctx, signal| {
        match signal {
          | Signal::PreRestart => on_signal.tell(String::from("PreRestart")),
          | Signal::PostStop => on_signal.tell(String::from("PostStop")),
          | _ => {},
        }
        Ok(Behaviors::same())
      },
    );

    // Restart on every failure, stop on the TestException.
    let actor = kit.spawn(supervision(behavior));

    actor.tell(String::from("adapt-fail"));
    signal_probe.expect_message(String::from("PostStop"));
    signal_probe.expect_terminated(&actor);
  }

  #[test]
  fn a_supervised_actor_must_apply_the_right_nested_supervision() {
    adapted_message_failure(|behavior| {
      Behaviors::supervise(Behaviors::supervise(behavior).on_failure::<TestError>(SupervisorStrategy::stop()))
        .on_failure_any(SupervisorStrategy::restart())
    });
  }

  #[test]
  fn a_supervised_actor_must_apply_the_right_flatten_supervision() {
    adapted_message_failure(|behavior| {
      Behaviors::supervise(behavior)
        .on_failure::<TestError>(SupervisorStrategy::stop())
        .on_failure_any(SupervisorStrategy::restart())
    });
  }

  /// The strategies of `allStrategies`.
  fn stop_strategy() -> SupervisorStrategy {
    SupervisorStrategy::stop()
  }

  fn restart_strategy() -> SupervisorStrategy {
    SupervisorStrategy::restart().into()
  }

  fn resume_strategy() -> SupervisorStrategy {
    SupervisorStrategy::resume()
  }

  fn backoff_strategy() -> SupervisorStrategy {
    SupervisorStrategy::restart_with_backoff(Duration::from_millis(1), Duration::from_millis(100), 2.0).into()
  }

  fn restart_with_limit_strategy() -> SupervisorStrategy {
    SupervisorStrategy::restart().with_limit(1, Duration::from_millis(100)).into()
  }

  /// "that is initially stopped should be stopped".
  fn initially_stopped_is_stopped(strategy: SupervisorStrategy) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let actor = kit.spawn(Behaviors::supervise(Behaviors::stopped::<Command>()).on_failure_any(strategy));
    kit.create_test_probe::<()>().expect_terminated_within(&actor, Duration::from_secs(3));
  }

  /// "that is stopped after setup should be stopped".
  fn stopped_after_setup_is_stopped(strategy: SupervisorStrategy) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let actor = kit
      .spawn(Behaviors::supervise(Behaviors::setup(|_ctx| Behaviors::stopped::<Command>())).on_failure_any(strategy));
    kit.create_test_probe::<()>().expect_terminated_within(&actor, Duration::from_secs(3));
  }

  /// "that is stopped after restart should be stopped".
  fn stopped_after_restart_is_stopped(strategy: SupervisorStrategy) {
    let kit = ActorTestKit::new("SupervisionSpec");
    let stop_in_setup = Arc::new(AtomicBool::new(false));
    let actor = kit.spawn(
      Behaviors::supervise(Behaviors::setup(move |_ctx| {
        if stop_in_setup.swap(true, Ordering::SeqCst) {
          return Behaviors::stopped();
        }
        Behaviors::try_receive_message(|msg: String| {
          if msg == "boom" {
            return Err(ActorError::from(TestError::new("boom")));
          }
          Ok(Behaviors::unhandled())
        })
      }))
      .on_failure::<TestError>(strategy),
    );

    LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
      actor.tell(String::from("boom"));
    });
    kit.create_test_probe::<()>().expect_terminated_within(&actor, Duration::from_secs(3));
  }

  #[test]
  fn supervision_with_the_stop_strategy_that_is_initially_stopped_should_be_stopped() {
    initially_stopped_is_stopped(stop_strategy());
  }

  #[test]
  fn supervision_with_the_stop_strategy_that_is_stopped_after_setup_should_be_stopped() {
    stopped_after_setup_is_stopped(stop_strategy());
  }

  #[test]
  fn supervision_with_the_stop_strategy_that_is_stopped_after_restart_should_be_stopped() {
    stopped_after_restart_is_stopped(stop_strategy());
  }

  #[test]
  fn supervision_with_the_restart_strategy_that_is_initially_stopped_should_be_stopped() {
    initially_stopped_is_stopped(restart_strategy());
  }

  #[test]
  fn supervision_with_the_restart_strategy_that_is_stopped_after_setup_should_be_stopped() {
    stopped_after_setup_is_stopped(restart_strategy());
  }

  #[test]
  fn supervision_with_the_restart_strategy_that_is_stopped_after_restart_should_be_stopped() {
    stopped_after_restart_is_stopped(restart_strategy());
  }

  #[test]
  fn supervision_with_the_resume_strategy_that_is_initially_stopped_should_be_stopped() {
    initially_stopped_is_stopped(resume_strategy());
  }

  #[test]
  fn supervision_with_the_resume_strategy_that_is_stopped_after_setup_should_be_stopped() {
    stopped_after_setup_is_stopped(resume_strategy());
  }

  // No second setup follows a resume, so the original has no "that is stopped
  // after restart" case for it.

  #[test]
  fn supervision_with_the_backoff_strategy_that_is_initially_stopped_should_be_stopped() {
    initially_stopped_is_stopped(backoff_strategy());
  }

  #[test]
  fn supervision_with_the_backoff_strategy_that_is_stopped_after_setup_should_be_stopped() {
    stopped_after_setup_is_stopped(backoff_strategy());
  }

  #[test]
  fn supervision_with_the_backoff_strategy_that_is_stopped_after_restart_should_be_stopped() {
    stopped_after_restart_is_stopped(backoff_strategy());
  }

  #[test]
  fn supervision_with_the_restart_with_limit_strategy_that_is_initially_stopped_should_be_stopped() {
    initially_stopped_is_stopped(restart_with_limit_strategy());
  }

  #[test]
  fn supervision_with_the_restart_with_limit_strategy_that_is_stopped_after_setup_should_be_stopped() {
    stopped_after_setup_is_stopped(restart_with_limit_strategy());
  }

  #[test]
  fn supervision_with_the_restart_with_limit_strategy_that_is_stopped_after_restart_should_be_stopped() {
    stopped_after_restart_is_stopped(restart_with_limit_strategy());
  }
}
