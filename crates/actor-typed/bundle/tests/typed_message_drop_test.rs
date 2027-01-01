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

//! A typed message whose `Drop` panics, on the default dispatcher of a real system (#3919).
//!
//! Pekko leaves a handled message to the garbage collector, which fails nobody
//! (`ActorCell.scala:578`). A message that no function of the user has taken is dropped by the
//! kernel: the panic is published as an `Error`, and the actor goes on. A function that takes the
//! message by value drops it itself, and its panic is a failure of the actor like any other.

use std::{sync::mpsc, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{
    dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings},
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Dropped,
  },
  event::EventClass,
};
use fraktor_actor_typed as _;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const DROP_PANIC: &str = "the message panics as it is dropped";

/// What the system logs for a message that nobody has taken. It names no actor, as none got it.
const UNTAKEN: &str = "swallowing the panic of a value that was dropped because nobody has taken it";

/// A test's name of its system, and what the child of that system runs.
type Case = (&'static str, fn() -> Behavior<Request>);

/// What the child is sent, and what it does with it is up to its behavior.
struct Request {
  number: u32,
  is_brittle: bool,
  seen: mpsc::Sender<Seen>,
}

impl Drop for Request {
  fn drop(&mut self) {
    // Nobody listens any more once the test has ended.
    drop(self.seen.send(Seen::Dropped(self.number)));
    assert!(!self.is_brittle, "{DROP_PANIC}");
  }
}

#[derive(Debug, PartialEq)]
enum Seen {
  Dropped(u32),
  Handled(u32),
  Error(String, String),
  DeadLetter,
  DroppedEvent,
  Terminated,
}

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

/// A system whose guardian watches one child that runs `behavior`.
struct Watched {
  system: ActorSystem<()>,
  child: ActorRef<Request>,
  sender: mpsc::Sender<Seen>,
  seen: mpsc::Receiver<Seen>,
}

impl Watched {
  fn start(name: &str, behavior: impl Fn() -> Behavior<Request> + Send + Sync + 'static) -> Self {
    let (sender, seen) = mpsc::channel();
    let (spawned, child) = mpsc::channel();
    let ended = sender.clone();
    let guardian = Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      let child = ctx.spawn(behavior(), "child");
      ctx.watch(&child);
      spawned.send(child).expect("the test waits for the child");
      let ended = ended.clone();
      Behaviors::receive_signal(move |_ctx: &mut dyn ActorContext<()>, signal| match signal {
        | Signal::Terminated(_) | Signal::ChildFailed(_) => {
          ended.send(Seen::Terminated).expect("the test listens");
          Behaviors::same()
        },
        | _ => Behaviors::unhandled(),
      })
    });
    // The listener that logs dead letters would hold every unhandled message for a while.
    let setup = ActorSystemSetup::empty().with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
    let system = ActorSystem::create_with_setup(guardian, name, setup).expect("the system starts");
    let child = child.recv_timeout(limit()).expect("the guardian spawns its child");
    let events = sender.clone();
    let listener = system.classic().downgrade().function_ref("events", move |_, message| {
      let event = if let Some(error) = message.downcast_ref::<Error>() {
        Seen::Error(error.log_source().to_string(), error.message().unwrap_or_default().to_string())
      } else if message.downcast_ref::<Dropped>().is_some() {
        Seen::DroppedEvent
      } else {
        Seen::DeadLetter
      };
      // Nobody listens any more once the test has ended.
      drop(events.send(event));
    });
    let stream = system.classic().event_stream();
    for class in [EventClass::of::<Error>(), EventClass::of::<Dropped>(), EventClass::of::<DeadLetter>()] {
      stream.subscribe(Some(listener.clone()), class);
    }
    Self { system, child, sender, seen }
  }

  fn request(&self, number: u32, is_brittle: bool) -> Request {
    Request { number, is_brittle, seen: self.sender.clone() }
  }

  /// Sends a message that panics as it is dropped and an ordinary one behind it, and returns what
  /// was seen until the second one was gone.
  fn send_brittle_and_ordinary(&self) -> Vec<Seen> {
    self.child.tell(self.request(1, true));
    self.child.tell(self.request(2, false));
    self.until(&Seen::Dropped(2))
  }

  fn until(&self, last: &Seen) -> Vec<Seen> {
    let mut seen = Vec::new();
    loop {
      let next = self.seen.recv_timeout(limit()).unwrap_or_else(|_| panic!("waiting for {last:?}, seen {seen:?}"));
      let is_last = next == *last;
      seen.push(next);
      if is_last {
        return seen;
      }
    }
  }

  fn is_running(&self) -> bool {
    !self.child.to_classic().expect("the child is a local actor").is_terminated()
  }

  fn drop_error(&self) -> Seen {
    Seen::Error(self.child.path().to_string(), DROP_PANIC.to_string())
  }

  /// Ends the system, and checks that no message was dropped twice and no other error published.
  fn end(mut self) {
    self.system.close().expect("the system ends within its limit");
    let is_late = |seen: &Seen| matches!(seen, Seen::Dropped(_) | Seen::Error(..));
    assert_eq!(self.seen.try_iter().filter(is_late).collect::<Vec<_>>(), []);
  }
}

/// Passes a message on by value, as an interceptor of an application does.
struct PassOn;

impl BehaviorInterceptor<Request> for PassOn {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Request>,
    message: Request,
    target: &ReceiveTarget<'_, Request>,
  ) -> Result<PartialReceive<Request>, ActorError> {
    target.apply(ctx, message)
  }
}

fn restarting(behavior: Behavior<Request>) -> Behavior<Request> {
  Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::restart())
}

#[test]
fn an_ignored_message_that_panics_as_it_is_dropped_does_not_fail_the_actor() {
  let cases: [Case; 2] = [
    ("drop-ignored", Behaviors::ignore),
    ("drop-signals", || Behaviors::receive_signal(|_ctx, _signal| Behaviors::same())),
  ];
  for (name, behavior) in cases {
    let watched = Watched::start(name, behavior);
    let seen = watched.send_brittle_and_ordinary();
    assert_eq!(seen, [Seen::Dropped(1), watched.drop_error(), Seen::Dropped(2)], "{name}");
    assert!(watched.is_running(), "{name}");
    watched.end();
  }
}

#[test]
fn an_ignored_message_is_no_failure_for_a_supervisor_or_below_an_interceptor() {
  let cases: [Case; 3] = [
    ("drop-supervised", || restarting(Behaviors::ignore())),
    ("drop-intercepted", || Behaviors::intercept(|| PassOn, Behaviors::ignore())),
    ("drop-both", || restarting(Behaviors::intercept(|| PassOn, restarting(Behaviors::ignore())))),
  ];
  for (name, behavior) in cases {
    let watched = Watched::start(name, behavior);
    let seen = watched.send_brittle_and_ordinary();
    assert_eq!(seen, [Seen::Dropped(1), watched.drop_error(), Seen::Dropped(2)], "{name}");
    assert!(watched.is_running(), "{name}");
    watched.end();
  }
}

#[test]
fn an_unhandled_message_that_panics_as_it_is_dropped_does_not_fail_the_actor() {
  let cases: [Case; 3] = [
    ("drop-empty", Behaviors::empty),
    ("drop-given-back", || Behaviors::receive_partial(|_ctx, request| PartialReceive::Unhandled(request))),
    ("drop-empty-intercepted", || restarting(Behaviors::intercept(|| PassOn, Behaviors::empty()))),
  ];
  for (name, behavior) in cases {
    let watched = Watched::start(name, behavior);
    let seen = watched.send_brittle_and_ordinary();
    assert_eq!(seen, [Seen::Dropped(1), watched.drop_error(), Seen::Dropped(2)], "{name}");
    assert!(watched.is_running(), "{name}");
    watched.end();
  }
}

#[test]
fn a_message_from_an_untyped_sender_that_nobody_takes_does_not_fail_the_actor() {
  struct Wrong(#[expect(dead_code, reason = "only its drop matters")] Request);

  for (name, is_wrong) in [("drop-raw", false), ("drop-wrong-type", true)] {
    let watched = Watched::start(name, Behaviors::ignore);
    let classic = watched.child.to_classic().expect("the child is a local actor");
    let brittle = watched.request(1, true);
    if is_wrong {
      classic.tell(Wrong(brittle), classic.no_sender());
    } else {
      classic.tell(brittle, classic.no_sender());
    }
    watched.child.tell(watched.request(2, false));
    let seen = watched.until(&Seen::Dropped(2));
    assert_eq!(seen, [Seen::Dropped(1), watched.drop_error(), Seen::Dropped(2)], "{name}");
    assert!(watched.is_running(), "{name}");
    watched.end();
  }
}

#[test]
fn an_adapted_message_that_nobody_takes_does_not_fail_the_actor() {
  struct Adapted(Request);

  let (made, adapter) = mpsc::channel();
  let watched = Watched::start("drop-adapted", move || {
    let made = made.clone();
    Behaviors::setup(move |ctx: &mut dyn ActorContext<Request>| {
      made.send(ctx.message_adapter(|Adapted(request)| request)).expect("the test waits for the adapter");
      Behaviors::ignore()
    })
  });
  let adapter: ActorRef<Adapted> = adapter.recv_timeout(limit()).expect("the child makes its adapter");
  adapter.tell(Adapted(watched.request(1, true)));
  adapter.tell(Adapted(watched.request(2, false)));
  let seen = watched.until(&Seen::Dropped(2));
  assert_eq!(seen, [Seen::Dropped(1), watched.drop_error(), Seen::Dropped(2)]);
  assert!(watched.is_running());
  watched.end();
}

#[test]
fn a_message_given_to_the_dead_letters_does_not_fail_the_actor() {
  let watched = Watched::start("drop-dead-letters", || {
    Behaviors::receive(|ctx: &mut dyn ActorContext<Request>, request| {
      ctx.send_to_dead_letters(request);
      Behaviors::same()
    })
  });
  let seen = watched.send_brittle_and_ordinary();
  assert_eq!(seen, [Seen::DeadLetter, Seen::Dropped(1), watched.drop_error(), Seen::DeadLetter, Seen::Dropped(2)]);
  assert!(watched.is_running());
  watched.end();
}

/// Nobody takes a message for an actor that has stopped, whether it goes by the reference or
/// straight to the dead letters. The sender goes on after each panic (#3953).
#[test]
fn a_message_that_no_actor_takes_does_not_fail_the_sender() {
  let watched = Watched::start("drop-stopped", Behaviors::stopped);
  assert_eq!(watched.until(&Seen::Terminated), [Seen::Terminated]);
  let dead_letters: ActorRef<Request> = watched.system.dead_letters();
  let log_source = "org.apache.pekko.actor.ActorSystemImpl(drop-stopped)";
  for target in [&watched.child, &dead_letters] {
    for number in [1, 2] {
      target.tell(watched.request(number, true));
      let logged = Seen::Error(log_source.to_string(), UNTAKEN.to_string());
      assert_eq!(watched.until(&logged), [Seen::DeadLetter, Seen::Dropped(number), logged]);
    }
  }
  watched.end();
}

/// The start fails, and the backoff outlasts the test, so the supervisor has no room for a message.
#[test]
fn a_message_that_a_full_restart_stash_refuses_does_not_fail_the_actor() {
  let watched = Watched::start("drop-stash-full", || {
    let backoff = SupervisorStrategy::restart_with_backoff(limit() * 10, limit() * 10, 0.0).with_stash_capacity(0);
    let failing: Behavior<Request> = Behaviors::setup(|_| panic!("the start fails"));
    Behaviors::supervise(failing).on_failure_any(backoff)
  });
  let seen = watched.send_brittle_and_ordinary();
  let ends = [Seen::DroppedEvent, Seen::Dropped(1), watched.drop_error(), Seen::DroppedEvent, Seen::Dropped(2)];
  let is_of_the_start = |seen: &Seen| matches!(seen, Seen::Error(_, text) if text.contains("the start fails"));
  assert_eq!(seen.into_iter().filter(|seen| !is_of_the_start(seen)).collect::<Vec<_>>(), ends);
  assert!(watched.is_running());
  watched.end();
}

/// The function gets the message by value, so the end of the message is a part of its call: the
/// kernel cannot tell this panic from another one of the function (2026-12-31, #3919).
#[test]
fn a_message_that_the_function_of_the_user_drops_fails_the_actor() {
  let watched = Watched::start("drop-taken", || {
    Behaviors::receive_message(|request: Request| {
      request.seen.send(Seen::Handled(request.number)).expect("the test listens");
      Behaviors::same()
    })
  });
  watched.child.tell(watched.request(1, true));
  let seen = watched.until(&Seen::Terminated);
  assert_eq!(seen, [Seen::Handled(1), Seen::Dropped(1), watched.drop_error(), Seen::Terminated]);
}
