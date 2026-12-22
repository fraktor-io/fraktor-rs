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

//! Behavioral equivalence tests for excluded classic Java API cases.
//!
//! Covers behavioral promises from Pekko v2.0.0 classic Java API tests that
//! were not directly asserted by existing Rust specs:
//! - `PatternsTest.java#testCSAfterDuration`: `pattern::after` stays pending until the full delay
//!   elapses so an immediately-ready future wins a race.
//! - `ReceiveBuilderTest.java`: `Actor::receive` + `Message::downcast_ref` handles concrete types,
//!   predicate guards, value equality, monomorphized generics (`Vec<String>` vs `Vec<i32>`), and
//!   safe `unhandled` rejection.

use core::{
  cell::Cell,
  future::{poll_fn, ready, Future},
  pin::{pin, Pin},
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext, Props, UnhandledMessage},
  event::EventClass,
  message::Message,
  pattern::after,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

#[derive(Default)]
struct ManualClock(Cell<Duration>);

impl ManualClock {
  fn after(&self, delay: Duration) -> impl Future<Output = ()> + '_ {
    let deadline = self.0.get() + delay;
    poll_fn(move |_| if self.0.get() >= deadline { Poll::Ready(()) } else { Poll::Pending })
  }

  fn advance(&self, duration: Duration) {
    self.0.set(self.0.get() + duration);
  }
}

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
  future.poll(&mut Context::from_waker(Waker::noop()))
}

async fn race_first<A, B, T>(first: A, second: B) -> T
where
  A: Future<Output = T>,
  B: Future<Output = T>,
{
  let mut first = pin!(first);
  let mut second = pin!(second);
  poll_fn(move |context| match first.as_mut().poll(context) {
    | Poll::Ready(value) => Poll::Ready(value),
    | Poll::Pending => second.as_mut().poll(context),
  })
  .await
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Msg1;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Msg2 {
  value: &'static str,
}

struct DispatchingActor {
  external_enabled: bool,
}

impl Actor for DispatchingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let reply = if message.downcast_ref::<Msg1>().is_some() && self.external_enabled {
      Some("match Msg1")
    } else if message.downcast_ref::<Msg2>().is_some_and(|m| m.value == "foo") {
      Some("match Msg2(foo)")
    } else if message.downcast_ref::<i32>() == Some(&17) {
      Some("match 17")
    } else if message.downcast_ref::<Vec<String>>().is_some() {
      Some("match Vec<String>")
    } else {
      None
    };

    match reply {
      | Some(text) => context.sender().tell(text, context.self_ref()),
      | None => context.unhandled(message),
    }
    Ok(())
  }
}

#[test]
fn after_waits_for_delay_so_immediate_future_wins_race() {
  let clock = ManualClock::default();
  let invoked = Cell::new(false);
  let mut delayed = pin!(after(
    Duration::from_millis(200),
    |delay| clock.after(delay),
    || {
      invoked.set(true);
      ready("world!")
    },
  ));

  assert_eq!(poll_once(delayed.as_mut()), Poll::Pending);
  assert!(!invoked.get());

  clock.advance(Duration::from_millis(199));
  assert_eq!(poll_once(delayed.as_mut()), Poll::Pending);
  assert!(!invoked.get());

  let raced = race_first(delayed.as_mut(), ready("Hello"));
  assert_eq!(poll_once(pin!(raced)), Poll::Ready("Hello"));
  assert!(!invoked.get());

  clock.advance(Duration::from_millis(1));
  assert_eq!(poll_once(delayed.as_mut()), Poll::Ready("world!"));
  assert!(invoked.get());
}

#[test]
fn receive_downcast_distinguishes_monomorphized_generics_and_rejects_mismatch() {
  let mut spec = FraktorSpec::new("JavaApiExclusionEquivalents");
  let mut unhandled_probe = TestProbe::new(spec.system_mut());
  spec.system().event_stream().subscribe(Some(unhandled_probe.ref_handle()), EventClass::of::<UnhandledMessage>());

  let actor = spec.system_mut().actor_of(Props::new(|| DispatchingActor { external_enabled: true }));
  let mut probe = TestProbe::new(spec.system_mut());

  probe.send(&actor, Msg1);
  probe.expect_msg("match Msg1");

  probe.send(&actor, Msg2 { value: "foo" });
  probe.expect_msg("match Msg2(foo)");

  probe.send(&actor, 17_i32);
  probe.expect_msg("match 17");

  probe.send(&actor, vec!["foo".to_owned()]);
  probe.expect_msg("match Vec<String>");

  probe.send(&actor, vec![1_i32, 2_i32]);
  let unhandled: UnhandledMessage = unhandled_probe.expect_msg_type();
  assert_eq!(unhandled.message().downcast_ref::<Vec<i32>>(), Some(&vec![1_i32, 2_i32]));
  assert_eq!(unhandled.recipient(), &actor);

  spec.terminate();
}

struct FallbackActor;

impl Actor for FallbackActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let reply = if message.downcast_ref::<Msg1>().is_some() { "match Msg1" } else { "match any" };
    context.sender().tell(reply, context.self_ref());
    Ok(())
  }
}

#[test]
fn receive_fallback_arm_handles_any_unmatched_message() {
  let mut spec = FraktorSpec::new("JavaApiExclusionFallback");
  let actor = spec.system_mut().actor_of(Props::new(|| FallbackActor));
  let mut probe = TestProbe::new(spec.system_mut());

  probe.send(&actor, Msg1);
  probe.expect_msg("match Msg1");

  probe.send(&actor, Msg2 { value: "foo" });
  probe.expect_msg("match any");

  probe.send(&actor, "hello".to_owned());
  probe.expect_msg("match any");

  probe.send(&actor, 42_i32);
  probe.expect_msg("match any");

  probe.send(&actor, vec![1_i32, 2_i32]);
  probe.expect_msg("match any");

  spec.terminate();
}
