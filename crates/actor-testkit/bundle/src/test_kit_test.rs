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

//! Unit tests for [`TestKit`](super::TestKit).

use std::panic::catch_unwind;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::WakeSignal;

use super::TestKit;
use crate::test_kit::ReceiveWhile;
use crate::test_kit::TestProbe;

mod receive_while_mbt_test;

use crate::fraktorspec::FraktorSpec;
use crate::test_kit_extension::TestTimeFactor;
use core::any::Any;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::thread;
fn test_kit() -> TestKit {
  TestKit::new(ActorSystem::new("TestKitSpec", Arc::new(ChannelBoundary::new())))
}

/// A signal whose wait lasts its whole time, and at whose end the message for
/// `target` arrives.
struct LateArrival {
  target: Arc<Mutex<Option<ActorRef>>>,
}

impl WakeSignal for LateArrival {
  fn notify(&self) {}

  fn wait(&self, max: Duration) -> bool {
    thread::sleep(max);
    let target = self.target.lock().unwrap().take();
    if let Some(target) = target {
      target.tell("hello", target.no_sender());
    }
    false
  }
}

struct SlowBoundary {
  inner: ChannelBoundary,
  signal: Arc<LateArrival>,
}

impl ShardBoundary for SlowBoundary {
  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    self.inner.monotonic_time()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    Some(Arc::clone(&self.signal) as Arc<dyn WakeSignal>)
  }
}

struct GreetThenBurst {
  test_actor: ActorRef,
  burst_target: ActorRef,
}

impl Actor for GreetThenBurst {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>().is_some() {
      self.test_actor.tell("hello", context.self_ref());
      self.burst_target.forward(Message::new(1usize), context);
    };
    Ok(())
  }
}

struct BurstOnly {
  remaining: Arc<Mutex<usize>>,
}

impl Actor for BurstOnly {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(next) = message.downcast_ref::<usize>().copied() else {
      return Ok(());
    };
    let mut remaining = self.remaining.lock().unwrap();
    if *remaining == 0 {
      return Ok(());
    }
    *remaining -= 1;
    context.self_ref().tell(next, context.self_ref());
    Ok(())
  }
}

#[test]
fn expect_msg_returns_the_expected_message() {
  let mut kit = test_kit();
  let test_actor = kit.test_actor();
  test_actor.tell("hello", test_actor.clone());

  let received = kit.expect_msg("hello");

  assert_eq!(received, *"hello");
}

#[test]
#[should_panic(expected = "expected")]
fn expect_msg_fails_on_a_different_value() {
  let mut kit = test_kit();
  let test_actor = kit.test_actor();
  test_actor.tell("goodbye", test_actor.clone());

  kit.expect_msg("hello");
}

#[test]
#[should_panic(expected = "timeout")]
fn expect_msg_times_out_when_nothing_arrives() {
  let mut kit = test_kit();

  kit.expect_msg_within(Duration::from_millis(50), "hello");
}

#[test]
fn expect_msg_receives_a_message_that_arrives_at_the_deadline() {
  let target = Arc::new(Mutex::new(None));
  let boundary =
    SlowBoundary { inner: ChannelBoundary::new(), signal: Arc::new(LateArrival { target: Arc::clone(&target) }) };
  let mut kit = TestKit::new(ActorSystem::new("TestKitSpec", Arc::new(boundary)));
  *target.lock().unwrap() = Some(kit.test_actor());

  let received = kit.expect_msg_within(Duration::from_millis(50), "hello");

  assert_eq!(received, *"hello");
}

#[test]
fn expect_msg_returns_as_soon_as_the_expected_message_arrives() {
  let mut kit = test_kit();
  let test_actor = kit.test_actor();
  let remaining = Arc::new(Mutex::new(10_000usize));
  let burst_target = kit.system_mut().actor_of(Props::new({
    let remaining = Arc::clone(&remaining);
    move || BurstOnly { remaining: Arc::clone(&remaining) }
  }));
  let actor = kit.system_mut().actor_of(Props::new(move || GreetThenBurst {
    test_actor: test_actor.clone(),
    burst_target: burst_target.clone(),
  }));

  actor.tell("go", actor.clone());
  kit.expect_msg("hello");

  assert!(*remaining.lock().unwrap() > 0, "the whole burst ran before expect_msg returned");
}

#[test]
fn expect_msg_times_out_while_an_actor_keeps_sending() {
  let mut kit = test_kit();
  let remaining = Arc::new(Mutex::new(20_000_000usize));
  let actor = kit.system_mut().actor_of(Props::new({
    let remaining = Arc::clone(&remaining);
    move || BurstOnly { remaining: Arc::clone(&remaining) }
  }));
  actor.tell(1usize, actor.clone());
  let started = Instant::now();

  let outcome = catch_unwind(AssertUnwindSafe(|| kit.expect_msg_within(Duration::from_millis(100), "hello")));

  let elapsed = started.elapsed();
  assert!(outcome.is_err(), "expect_msg returned although the expected message never arrived");
  assert!(
    elapsed < kit.test_kit_settings().dilated(Duration::from_secs(2)),
    "expect_msg checked its deadline after {elapsed:?}, only once the burst had drained"
  );
}

struct EndlessSender;

impl Actor for EndlessSender {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<usize>().is_some() {
      context.self_ref().tell(1usize, context.self_ref());
    };
    Ok(())
  }
}

#[test]
fn await_assert_times_out_while_an_actor_keeps_sending() {
  let mut kit = test_kit();
  let actor = kit.system_mut().actor_of(Props::new(|| EndlessSender));
  actor.tell(1usize, actor.clone());
  let started = Instant::now();

  let outcome = catch_unwind(AssertUnwindSafe(|| {
    kit.await_assert(Duration::from_millis(200), TestTimeFactor::from_env().dilated(Duration::from_millis(10)), || {
      panic!("the assertion never holds");
    });
  }));

  let elapsed = started.elapsed();
  assert!(outcome.is_err(), "await_assert returned although the assertion never held");
  assert!(
    elapsed < kit.test_kit_settings().dilated(Duration::from_secs(4)),
    "await_assert checked its deadline after {elapsed:?}, only once the burst had drained"
  );
}

#[test]
fn expect_no_message_times_out_while_an_actor_keeps_sending() {
  let mut kit = test_kit();
  let actor = kit.system_mut().actor_of(Props::new(|| EndlessSender));
  actor.tell(1usize, actor.clone());
  let started = Instant::now();

  kit.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(200)));

  let elapsed = started.elapsed();
  assert!(
    elapsed < kit.test_kit_settings().dilated(Duration::from_secs(4)),
    "expect_no_message checked its deadline after {elapsed:?}, only once the burst had drained"
  );
}

#[test]
fn eventually_retries_within_the_remaining_time_when_the_interval_is_longer() {
  let mut kit = test_kit();
  let started = Instant::now();
  let mut attempts = 0;

  kit.eventually(Duration::from_millis(200), TestTimeFactor::from_env().dilated(Duration::from_secs(1)), || {
    attempts += 1;
    assert!(
      started.elapsed() >= TestTimeFactor::from_env().dilated(Duration::from_millis(50)),
      "the assertion held before the message could arrive"
    );
  });

  assert!(attempts >= 2, "eventually failed before the remaining time could be retried");
}

fn failure_text(failure: Box<dyn Any + Send>) -> String {
  match failure.downcast::<String>() {
    | Ok(text) => *text,
    | Err(failure) => failure.downcast::<&'static str>().map(|text| text.to_string()).unwrap_or_default(),
  }
}

#[test]
fn expect_no_message_with_zero_max_fails_on_a_queued_message_and_takes_it() {
  let mut kit = test_kit();
  let test_actor = kit.test_actor();
  test_actor.tell("hello", test_actor.clone());

  let failure = catch_unwind(AssertUnwindSafe(|| {
    kit.expect_no_message(Duration::ZERO);
  }))
  .expect_err("expect_no_message succeeded although a message was queued");

  assert!(failure_text(failure).contains("received unexpected message"));
  kit.expect_no_message(Duration::ZERO);
}

#[test]
fn expect_no_message_failure_keeps_last_message() {
  let mut kit = test_kit();
  let test_actor = kit.test_actor();
  test_actor.tell("a", test_actor.clone());
  kit.expect_msg("a");
  test_actor.tell("b", test_actor.clone());

  let outcome = catch_unwind(AssertUnwindSafe(|| {
    kit.expect_no_message(Duration::ZERO);
  }));
  assert!(outcome.is_err(), "expect_no_message succeeded although a message was queued");

  let last = kit.last_message().expect("expectMsg recorded a last message");
  assert_eq!(*last.message(), *"a");
}

#[test]
fn expect_msg_all_class_of_shares_one_deadline() {
  use crate::test_kit::expected_messages::ClassOf;

  let mut kit = test_kit();
  let test_actor = kit.test_actor();
  test_actor.tell(42_i32, test_actor.clone());
  let started = Instant::now();

  let outcome = catch_unwind(AssertUnwindSafe(|| {
    kit.expect_msg_all_class_of_within(Duration::from_millis(200), &[ClassOf::of::<i32>(), ClassOf::of::<i32>()])
  }));

  let elapsed = started.elapsed();
  let failure = outcome.expect_err("expect_msg_all_class_of succeeded although only one message arrived");
  let text = failure_text(failure);
  assert!(text.contains("while expecting 2 messages (got 1)"), "unexpected failure text: {text}");
  assert!(
    elapsed < kit.test_kit_settings().dilated(Duration::from_millis(400)),
    "expect_msg_all_class_of waited {elapsed:?}, which is longer than one deadline"
  );
}

#[test]
fn expect_msg_all_class_of_fails_on_a_message_of_another_type() {
  use crate::test_kit::expected_messages::ClassOf;

  let mut kit = test_kit();
  let test_actor = kit.test_actor();
  test_actor.tell(42_i32, test_actor.clone());
  test_actor.tell("x", test_actor.clone());

  let outcome = catch_unwind(AssertUnwindSafe(|| {
    kit.expect_msg_all_class_of_within(Duration::from_secs(1), &[ClassOf::of::<i32>(), ClassOf::of::<i32>()])
  }));

  let failure = outcome.expect_err("expect_msg_all_class_of succeeded although a message of another type arrived");
  let text = failure_text(failure);
  assert!(text.contains("found non-matching object(s)"), "unexpected failure text: {text}");
  assert!(text.contains("\"x\""), "unexpected failure text: {text}");
}

#[test]
fn expect_msg_all_conforming_of_returns_every_received_message_in_arrival_order() {
  use crate::test_kit::expected_messages::ClassOf;

  let mut kit = test_kit();
  let test_actor = kit.test_actor();
  test_actor.tell(1_i32, test_actor.clone());
  test_actor.tell(2_i32, test_actor.clone());

  let values =
    kit.expect_msg_all_conforming_of_within(Duration::from_secs(1), &[ClassOf::of::<i32>(), ClassOf::of::<i32>()]);

  assert_eq!(values, vec![1, 2]);
}

fn send_all(kit: &TestKit, messages: &[usize]) {
  let test_actor = kit.test_actor();
  for message in messages {
    test_actor.tell(*message, test_actor.clone());
  }
}

fn small(message: &Message) -> Option<usize> {
  message.downcast_ref::<usize>().copied().filter(|value| *value < 10)
}

#[test]
fn receive_while_collects_messages_until_one_does_not_match() {
  let mut kit = test_kit();
  send_all(&kit, &[1, 2, 30, 4]);

  let received = kit.receive_while(ReceiveWhile::new().max(Duration::from_millis(200)), small);

  assert_eq!(received, vec![1, 2]);
  assert_eq!(kit.expect_msg_type::<usize>(), 30);
  assert_eq!(kit.expect_msg_type::<usize>(), 4);
}

#[test]
fn receive_while_keeps_the_last_matched_message_as_the_last_message() {
  let mut kit = test_kit();
  send_all(&kit, &[1, 2, 30]);

  let _ = kit.receive_while(ReceiveWhile::new().max(Duration::from_millis(200)), small);

  let last = kit.last_message().expect("a message matched");
  assert_eq!(last.downcast_ref::<usize>(), Some(&2));
}

#[test]
fn receive_while_stops_after_the_given_number_of_messages() {
  let mut kit = test_kit();
  send_all(&kit, &[1, 2, 3]);

  let received = kit.receive_while(ReceiveWhile::new().max(Duration::from_millis(200)).messages(2), small);

  assert_eq!(received, vec![1, 2]);
  assert_eq!(kit.expect_msg_type::<usize>(), 3);
}

#[test]
fn receive_while_returns_what_it_has_when_max_passes() {
  let mut kit = test_kit();
  send_all(&kit, &[1]);
  let started = Instant::now();

  let received = kit.receive_while(ReceiveWhile::new().max(Duration::from_millis(100)), small);

  assert_eq!(received, vec![1]);
  assert!(started.elapsed() >= kit.test_kit_settings().dilated(Duration::from_millis(100)));
  assert!(kit.last_message().is_some_and(|last| last.downcast_ref::<usize>() == Some(&1)));
}

#[test]
fn receive_while_stops_when_idle_passes_between_messages() {
  let mut kit = test_kit();
  send_all(&kit, &[1]);
  let started = Instant::now();

  let received =
    kit.receive_while(ReceiveWhile::new().max(Duration::from_secs(3)).idle(Duration::from_millis(50)), small);

  assert_eq!(received, vec![1]);
  assert!(started.elapsed() < kit.test_kit_settings().dilated(Duration::from_secs(1)));
}

#[test]
fn receive_while_with_no_match_returns_nothing_and_leaves_the_message_queued() {
  let mut kit = test_kit();
  send_all(&kit, &[42]);

  let received: Vec<()> = kit.receive_while(ReceiveWhile::new().max(Duration::from_secs(1)), |_| None);

  assert!(received.is_empty());
  assert!(kit.last_message().is_none());
  assert_eq!(kit.expect_msg_type::<usize>(), 42);
}

#[test]
fn receive_while_without_max_uses_the_remaining_time_of_within() {
  let mut spec = FraktorSpec::new("TestKitSpec");
  let started = Instant::now();

  let received =
    spec.within(Duration::from_millis(200), |spec| spec.test_kit_mut().receive_while(ReceiveWhile::new(), small));

  assert!(received.is_empty());
  assert!(started.elapsed() >= spec.test_kit_settings().dilated(Duration::from_millis(200)));
  assert!(started.elapsed() < spec.test_kit_settings().dilated(Duration::from_secs(2)));
}

#[test]
fn receive_while_dilates_max() {
  let factor = TestTimeFactor::new(3.0);
  let mut spec = FraktorSpec::with_time_factor("TestKitSpec", factor);
  let started = Instant::now();

  let received = spec.test_kit_mut().receive_while(ReceiveWhile::new().max(Duration::from_millis(100)), small);

  assert!(received.is_empty());
  assert!(started.elapsed() >= factor.dilated(Duration::from_millis(100)));
}

#[test]
fn unwatch_withdraws_the_watch_of_the_test_actor() {
  let mut kit = test_kit();
  let watched = TestProbe::with_name(kit.system_mut(), "watched").ref_handle();
  let unwatched = TestProbe::with_name(kit.system_mut(), "unwatched").ref_handle();
  kit.watch(&unwatched);
  kit.unwatch(&unwatched);
  kit.watch(&watched);

  kit.system_mut().run_until_idle();
  kit.system_mut().stop(&unwatched);
  kit.system_mut().stop(&watched);

  assert_eq!(kit.expect_msg_terminated(Duration::from_secs(1)).target(), &watched);
  kit.expect_no_message(Duration::ZERO);
}

#[test]
fn await_cond_runs_the_system_until_the_condition_holds() {
  let mut kit = test_kit();
  let seen = Arc::new(Mutex::new(false));
  let flag = Arc::clone(&seen);
  let actor = kit.system_mut().actor_of(Props::new(move || SetFlag { seen: Arc::clone(&flag) }));
  actor.tell("set", actor.clone());

  kit.await_cond(|| *seen.lock().unwrap(), Duration::from_secs(2));

  assert!(*seen.lock().unwrap());
}

#[test]
#[should_panic(expected = "timeout")]
fn await_cond_fails_when_the_condition_never_holds() {
  let mut kit = test_kit();

  kit.await_cond(|| false, Duration::from_millis(50));
}

struct SetFlag {
  seen: Arc<Mutex<bool>>,
}

impl Actor for SetFlag {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    *self.seen.lock().unwrap() = true;
    Ok(())
  }
}

/// Every queue of at most `max_length` values drawn from `0..values`.
fn bounded_queues(max_length: usize, values: usize) -> Vec<Vec<usize>> {
  let mut queues = vec![Vec::new()];
  let mut frontier = vec![Vec::new()];
  for _ in 0..max_length {
    frontier = frontier
      .into_iter()
      .flat_map(|queue: Vec<usize>| {
        (0..values).map(move |value| {
          let mut next = queue.clone();
          next.push(value);
          next
        })
      })
      .collect();
    queues.extend(frontier.iter().cloned());
  }
  queues
}

// Property (specs/interface/receive_while_contract.qnt, `nothingLostOrReordered`,
// `pickedOnlyAccepted`, `withinLimit` and `lastIsLastPicked`): for every queue
// of up to 4 messages from 0..4, with even messages accepted, and every limit
// from none to 4, the call returns the longest accepted prefix cut at the
// limit, the rest of the queue stays queued in order, and the last message is
// the last one picked, or with a limit of 0 the one from before the call.
// Checked over the whole bounded domain.
#[test]
fn receive_while_takes_the_accepted_prefix_and_keeps_the_rest_for_every_bounded_queue() {
  let mut kit = test_kit();
  let limits = [None, Some(0), Some(1), Some(2), Some(3), Some(4)];
  for queue in bounded_queues(4, 4) {
    for limit in limits {
      let before = kit.last_message().and_then(|last| last.downcast_ref::<usize>().copied());
      send_all(&kit, &queue);
      let mut call = ReceiveWhile::new().max(Duration::from_millis(1));
      if let Some(limit) = limit {
        call = call.messages(limit);
      }

      let picked = kit.receive_while(call, |message| message.downcast_ref::<usize>().copied().filter(|v| v % 2 == 0));

      let accepted = queue.iter().take_while(|value| *value % 2 == 0).count();
      let expected = accepted.min(limit.unwrap_or(usize::MAX));
      assert_eq!(picked, queue[..expected], "queue {queue:?}, limit {limit:?}");
      let last = kit.last_message().and_then(|last| last.downcast_ref::<usize>().copied());
      let expected_last = if limit == Some(0) { before } else { picked.last().copied() };
      assert_eq!(last, expected_last, "queue {queue:?}, limit {limit:?}");
      let rest: Vec<usize> = kit
        .receive_n(queue.len() - expected, Duration::from_secs(1))
        .iter()
        .map(|received| *received.downcast_ref::<usize>().expect("a usize message"))
        .collect();
      assert_eq!(rest, queue[expected..], "queue {queue:?}, limit {limit:?}");
    }
  }
}

// Pekko's `receiveWhile` returns before its first `receiveOne` when `messages`
// is 0, so `lastMessage` keeps the value it had before the call.
#[test]
fn receive_while_with_a_limit_of_zero_keeps_the_previous_last_message() {
  let mut kit = test_kit();
  send_all(&kit, &[5, 6]);
  assert_eq!(kit.expect_msg_type::<usize>(), 5);

  let received: Vec<usize> = kit.receive_while(ReceiveWhile::new().max(Duration::from_millis(50)).messages(0), small);

  assert!(received.is_empty());
  let last = kit.last_message().and_then(|last| last.downcast_ref::<usize>().copied());
  assert_eq!(last, Some(5));
  assert_eq!(kit.expect_msg_type::<usize>(), 6);
}
