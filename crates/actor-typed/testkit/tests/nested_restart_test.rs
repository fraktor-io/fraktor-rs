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

//! Restarts below and above wrapping behaviors in a running actor: which
//! layers are fresh afterwards, and how many `Terminated` each layer sees
//! (#1411).
//!
//! Every actor here runs this stack, from the outside in:
//!
//! ```text
//! supervise(OuterError) > intercept(Tagger) > transform_messages > supervise(InnerError) > with_timers > setup
//! ```
//!
//! The order of the events follows `Supervision.scala:224-280, 317-432` of
//! Apache Pekko v2.0.0.

use std::{
  convert::Infallible,
  error::Error,
  fmt,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{
    Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal, SignalTarget, SupervisorStrategy,
  },
  context::ActorContext,
  stash::StashBuffer,
  timer::TimerScheduler,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

const CHILD: &str = "watched";

/// The failure that the inner supervisor handles.
#[derive(Debug)]
struct InnerError;

impl fmt::Display for InnerError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("inner")
  }
}

impl Error for InnerError {}

/// The failure that only the outer supervisor handles.
#[derive(Debug)]
struct OuterError;

impl fmt::Display for OuterError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("outer")
  }
}

impl Error for OuterError {}

/// Names the supervisor that handles a failure.
#[derive(Clone, Copy, Debug)]
enum Level {
  Inner,
  Outer,
}

impl Level {
  fn failure(self) -> ActorError {
    match self {
      | Self::Inner => ActorError::from(InnerError),
      | Self::Outer => ActorError::from(OuterError),
    }
  }
}

#[derive(Clone, Debug)]
enum Command {
  Ping,
  Fail(Level),
  /// Fails with [`InnerError`] while a behavior that the stash hands the
  /// message to handles it.
  FailInUnstash,
  /// Starts a timer whose key and tick carry this name.
  StartTimer(&'static str, Duration),
  SpawnWatched,
  WatchAgain,
  StopChild,
}

/// What `transform_messages` makes of a [`Command`].
#[derive(Clone, Debug)]
enum Inner {
  Command(Command),
  Tick(&'static str),
}

/// Reports what passes it, with the number of its own incarnation.
struct Tagger {
  incarnation: usize,
  events: ActorRef<String>,
}

impl BehaviorInterceptor<Command, Command> for Tagger {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Command>,
    message: Command,
    target: &ReceiveTarget<'_, Command>,
  ) -> Result<PartialReceive<Command>, ActorError> {
    if matches!(message, Command::Ping) {
      self.events.tell(format!("outer-{} ping", self.incarnation));
    }
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<Command>,
    signal: &Signal,
    target: &SignalTarget<'_, Command>,
  ) -> Result<Behavior<Command>, ActorError> {
    report_signal(&self.events, &format!("outer-{}", self.incarnation), signal);
    target.apply(ctx, signal)
  }
}

fn report_signal(events: &ActorRef<String>, layer: &str, signal: &Signal) {
  match signal {
    | Signal::PreRestart => events.tell(format!("{layer} pre-restart")),
    | Signal::Terminated(_) => events.tell(format!("{layer} terminated")),
    | _ => {},
  }
}

/// Counts the starts of the two layers and reports to the probes of a test.
#[derive(Clone)]
struct Layers {
  outer_starts: Arc<AtomicUsize>,
  inner_starts: Arc<AtomicUsize>,
  events: ActorRef<String>,
  children: ActorRef<ActorRef<()>>,
}

impl Layers {
  fn stack(self, inner: SupervisorStrategy, outer: SupervisorStrategy) -> Behavior<Command> {
    let layers = self.clone();
    let supervised = Behaviors::supervise(self.innermost()).on_failure::<InnerError>(inner);
    let transformed = supervised.transform_messages(|command: Command| Some(Inner::Command(command)));
    let tagger = move || Tagger {
      incarnation: layers.outer_starts.fetch_add(1, Ordering::SeqCst) + 1,
      events: layers.events.clone(),
    };
    Behaviors::supervise(Behaviors::intercept(tagger, transformed)).on_failure::<OuterError>(outer)
  }

  fn innermost(self) -> Behavior<Inner> {
    Behaviors::with_timers(move |timers: TimerScheduler<Inner>| {
      let layers = self.clone();
      Behaviors::with_stash(1, move |stash| {
        let incarnation = layers.inner_starts.fetch_add(1, Ordering::SeqCst) + 1;
        layers.handler(incarnation, timers.clone(), stash)
      })
    })
  }

  fn handler(&self, incarnation: usize, timers: TimerScheduler<Inner>, stash: StashBuffer<Inner>) -> Behavior<Inner> {
    let layers = self.clone();
    let signals = self.events.clone();
    Behaviors::try_receive_with_signal(
      move |ctx: &mut dyn ActorContext<Inner>, message| {
        let command = match message {
          | Inner::Command(command) => command,
          | Inner::Tick(name) => {
            layers.events.tell(format!("inner-{incarnation} tick {name}"));
            return Ok(Behaviors::same());
          },
        };
        match command {
          | Command::Ping => layers.events.tell(format!("inner-{incarnation} ping")),
          | Command::Fail(level) => return Err(level.failure()),
          | Command::FailInUnstash => {
            stash.stash(Inner::Tick("stashed"));
            return stash.try_unstash_all(ctx, layers.failing(incarnation));
          },
          | Command::StartTimer(name, delay) => {
            timers.start_single_timer(name, Inner::Tick(name), delay).expect("the scheduler takes the timer")
          },
          | Command::SpawnWatched => {
            let child = ctx.spawn(Behaviors::receive(|_ctx, _message: ()| Behaviors::stopped()), CHILD);
            ctx.watch(&child);
            layers.children.tell(child);
          },
          | Command::WatchAgain => {
            let child = running_child(ctx);
            ctx.watch(&child);
          },
          | Command::StopChild => {
            let child = running_child(ctx);
            ctx.stop_child(&child);
          },
        }
        Ok(Behaviors::same())
      },
      move |_ctx, signal| {
        report_signal(&signals, &format!("inner-{incarnation}"), signal);
        Ok(Behaviors::same())
      },
    )
  }

  /// The behavior that an unstash runs, which differs from the one that the
  /// actor runs when the message arrives.
  fn failing(&self, incarnation: usize) -> Behavior<Inner> {
    let signals = self.events.clone();
    Behaviors::try_receive_with_signal(
      |_ctx, _message| Err(Level::Inner.failure()),
      move |_ctx, signal| {
        report_signal(&signals, &format!("unstashed-{incarnation}"), signal);
        Ok(Behaviors::same())
      },
    )
  }
}

fn running_child(ctx: &dyn ActorContext<Inner>) -> ActorRef<Infallible> {
  ctx.child(CHILD).expect("the child runs")
}

/// An actor that runs the stack, with the probes it reports to.
struct Running {
  kit: ActorTestKit,
  events: TestProbe<String>,
  children: TestProbe<ActorRef<()>>,
  actor: ActorRef<Command>,
}

impl Running {
  fn start(name: &str, inner: SupervisorStrategy, outer: SupervisorStrategy) -> Self {
    let kit = ActorTestKit::new(name);
    let events = kit.create_test_probe::<String>();
    let children = kit.create_test_probe::<ActorRef<()>>();
    let layers = Layers {
      outer_starts: Arc::default(),
      inner_starts: Arc::default(),
      events: events.actor_ref().clone(),
      children: children.actor_ref().clone(),
    };
    let actor = kit.spawn(layers.stack(inner, outer));
    Self { kit, events, children, actor }
  }

  fn dilated(&self, duration: Duration) -> Duration {
    self.kit.test_kit_settings().dilated(duration)
  }

  fn expect(&self, expected: &[&str]) {
    for event in expected {
      self.events.expect_message(String::from(*event));
    }
  }

  /// Expects that the next message passes the outer layer of incarnation
  /// `outer` and reaches the inner behavior of incarnation `inner`.
  fn expect_ping(&self, outer: usize, inner: usize) {
    self.actor.tell(Command::Ping);
    self.expect(&[&format!("outer-{outer} ping"), &format!("inner-{inner} ping")]);
  }

  fn spawn_watched(&self) -> ActorRef<()> {
    self.actor.tell(Command::SpawnWatched);
    self.children.receive_message()
  }
}

fn restart() -> SupervisorStrategy {
  SupervisorStrategy::restart().into()
}

fn keeping_children() -> SupervisorStrategy {
  SupervisorStrategy::restart().with_stop_children(false).into()
}

#[test]
fn only_the_layers_below_the_supervisor_that_restarts_are_fresh() {
  let running = Running::start("nested-restart-layers", restart(), restart());
  running.expect_ping(1, 1);

  running.actor.tell(Command::Fail(Level::Inner));
  running.expect(&["inner-1 pre-restart"]);
  running.expect_ping(1, 2);

  running.actor.tell(Command::Fail(Level::Outer));
  running.expect(&["outer-1 pre-restart", "inner-2 pre-restart"]);
  running.expect_ping(2, 3);

  running.actor.tell(Command::Fail(Level::Inner));
  running.expect(&["inner-3 pre-restart"]);
  running.expect_ping(2, 4);
  running.events.expect_no_message();
}

/// `PreRestart` goes to the behavior that failed inside the unstash
/// (`Supervision.scala:326-335`), not to the one that the actor ran.
#[test]
fn a_failure_during_an_unstash_signals_the_unstashed_behavior_below_the_layers() {
  let running = Running::start("nested-restart-unstash", restart(), restart());

  running.actor.tell(Command::FailInUnstash);
  running.expect(&["unstashed-1 pre-restart"]);
  running.expect_ping(1, 2);
  running.events.expect_no_message();
}

#[test]
fn a_restart_cancels_the_timer_of_the_failed_behavior_and_the_fresh_one_starts_its_own() {
  let running = Running::start("nested-restart-timers", restart(), restart());
  let early = running.dilated(Duration::from_millis(200));
  let late = running.dilated(Duration::from_millis(400));
  for (level, pre_restart, outer, inner) in [
    (Level::Inner, &["inner-1 pre-restart"][..], 1, 2),
    (Level::Outer, &["outer-1 pre-restart", "inner-2 pre-restart"][..], 2, 3),
  ] {
    running.actor.tell(Command::StartTimer("old", early));
    running.actor.tell(Command::Fail(level));
    running.expect(pre_restart);
    running.expect_ping(outer, inner);
    running.actor.tell(Command::StartTimer("new", late));
    // Without the cancellation the old timer fires ahead of the new one. A
    // tick is of the inner type, so it does not pass the outer interceptor.
    running.expect(&[&format!("inner-{inner} tick new")]);
  }
  running.events.expect_no_message();
}

/// The supervisor stops the child, watches it itself, and keeps the
/// `Terminated` from the behavior below it (`Supervision.scala:260-267`). A
/// layer above that supervisor still sees the signal pass.
fn assert_stopped_child_is_not_reported(name: &str, inner: SupervisorStrategy, outer: SupervisorStrategy) {
  let running = Running::start(name, inner, outer);

  let first = running.spawn_watched();
  running.actor.tell(Command::Fail(Level::Inner));
  running.expect(&["inner-1 pre-restart", "outer-1 terminated"]);
  running.children.expect_terminated(&first);
  running.expect_ping(1, 2);

  // The name is free again, and the watch of the new child is a new one.
  let second = running.spawn_watched();
  running.actor.tell(Command::Fail(Level::Outer));
  running.expect(&["outer-1 pre-restart", "inner-2 pre-restart"]);
  running.children.expect_terminated(&second);
  running.expect_ping(2, 3);

  let third = running.spawn_watched();
  running.actor.tell(Command::StopChild);
  running.expect(&["outer-2 terminated", "inner-3 terminated"]);
  running.children.expect_terminated(&third);
  running.expect_ping(2, 3);
  running.events.expect_no_message();
}

#[test]
fn a_restart_does_not_report_the_children_it_stops() {
  assert_stopped_child_is_not_reported("nested-restart-stops-children", restart(), restart());
}

#[test]
fn a_backoff_does_not_report_the_children_it_stops() {
  let kit = ActorTestKit::new("nested-restart-settings");
  let delay = kit.test_kit_settings().dilated(Duration::from_millis(20));
  let backoff = || SupervisorStrategy::restart_with_backoff(delay, delay, 0.0).into();
  assert_stopped_child_is_not_reported("nested-backoff-stops-children", backoff(), backoff());
}

#[test]
fn a_kept_child_is_reported_once_however_often_the_layers_restarted() {
  for watch_again in [false, true] {
    let running = Running::start("nested-restart-keeps-child", keeping_children(), keeping_children());
    let child = running.spawn_watched();

    running.actor.tell(Command::Fail(Level::Inner));
    running.actor.tell(Command::Fail(Level::Outer));
    running.expect(&["inner-1 pre-restart", "outer-1 pre-restart", "inner-2 pre-restart"]);
    if watch_again {
      running.actor.tell(Command::WatchAgain);
    }
    running.expect_ping(2, 3);

    // `StopChild` finds the child, so both restarts left it running.
    running.actor.tell(Command::StopChild);
    running.expect(&["outer-2 terminated", "inner-3 terminated"]);
    running.children.expect_terminated(&child);
    running.expect_ping(2, 3);
    running.events.expect_no_message();
  }
}

#[test]
fn a_kept_child_that_ends_during_a_backoff_is_reported_once_to_the_fresh_behavior() {
  let kit = ActorTestKit::new("nested-restart-settings");
  let delay = kit.test_kit_settings().dilated(Duration::from_millis(200));
  let backoff = SupervisorStrategy::restart_with_backoff(delay, delay, 0.0).with_stop_children(false);
  let running = Running::start("nested-backoff-keeps-child", backoff.into(), restart());
  let child = running.spawn_watched();

  running.actor.tell(Command::Fail(Level::Inner));
  running.expect(&["inner-1 pre-restart"]);
  child.tell(());
  running.children.expect_terminated(&child);
  // The signal waits in the stash of the inner supervisor for the restart.
  running.expect(&["outer-1 terminated", "inner-2 terminated"]);
  running.expect_ping(1, 2);
  running.events.expect_no_message();
}
