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

//! `EventSourcedBehaviorStashSpec.scala:44-793` over the chaos journal.

mod event_sourced_behavior {
  mod chaos_journal;

  pub(crate) use chaos_journal::chaos_test_kit;
}

use std::{
  ops::RangeInclusive,
  panic::panic_any,
  sync::{
    mpsc::{self, Receiver},
    Arc, Mutex,
  },
  thread,
  time::Duration,
};

use event_sourced_behavior::chaos_test_kit;
use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{poison_pill::PoisonPill, Behavior, Behaviors, Signal, SupervisorStrategy},
  stash::StashOverflowError,
};
use fraktor_persistence_testkit::dilated;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior, ReplyEffect},
  signal::{EffectorSignal, EventSourcedSignal},
  EventAdapter,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestError,
};
use serde::{Deserialize, Serialize};

const LONG: Duration = Duration::from_secs(10);

/// `stash-capacity` in `persistence-typed/src/main/resources/reference.conf:29`.
const DEFAULT_STASH_CAPACITY: u64 = 4096;

type Toggle = EventSourcedBehavior<String, String, bool>;

#[derive(Clone, Debug, PartialEq)]
struct Ack(String);

fn ack(id: impl Into<String>) -> Ack {
  Ack(id.into())
}

#[derive(Clone)]
enum Command {
  /// Unstashes and changes to active mode.
  Activate(String, ActorRef<Ack>),
  /// Changes to inactive mode, which stashes each `Increment`.
  Deactivate(String, ActorRef<Ack>),
  /// Persists `Incremented` in active mode, and is stashed otherwise.
  Increment(String, ActorRef<Ack>),
  /// Persists `ValueUpdated` in both modes.
  UpdateValue(String, u64, ActorRef<Ack>),
  /// Answers the current state in both modes.
  GetValue(ActorRef<State>),
  Unhandled,
  Throw(String, ActorRef<Ack>),
  IncrementThenThrow,
  Slow(String, Arc<Mutex<Receiver<()>>>, ActorRef<Ack>),
}

#[derive(Clone, Copy, Deserialize, Serialize)]
enum Event {
  Incremented(u64),
  ValueUpdated(u64),
  Activated,
  Deactivated,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct State {
  value: u64,
  active: bool,
}

/// Stands for the serialization of the events between JVM objects and bytes.
struct JsonAdapter;

impl EventAdapter<Event> for JsonAdapter {
  fn adapt_to_journal(&self, event: &Event) -> Message {
    Message::new(serde_json::to_string(event).expect("an event is valid JSON"))
  }

  fn adapt_from_journal(&self, payload: &Message, _: &str) -> Result<Vec<Event>, ActorError> {
    let text = payload.downcast_ref::<String>().ok_or_else(|| ActorError::message("not a string"))?;
    serde_json::from_str(text).map(|event| vec![event]).map_err(|cause| ActorError::message(cause.to_string()))
  }
}

/// `EventSourcedBehaviorStashSpec.scala:85-90`.
fn counter(persistence_id: &str, signals: Option<ActorRef<String>>) -> Behavior<Command> {
  let id = persistence_id.to_owned();
  Behaviors::supervise(Behaviors::setup(move |_| event_sourced_counter(&id, signals.clone())))
    .on_failure_any(SupervisorStrategy::restart().with_logging_enabled(false))
}

/// `EventSourcedBehaviorStashSpec.scala:92-124`.
fn event_sourced_counter(persistence_id: &str, signals: Option<ActorRef<String>>) -> Behavior<Command> {
  EventSourcedBehavior::with_enforced_replies(
    persistence_id,
    State { value: 0, active: true },
    |state: &State, command: &Command| if state.active { active(state, command) } else { inactive(state, command) },
    |state: State, event: &Event| match *event {
      | Event::Incremented(delta) => {
        assert!(state.active, "incremented while inactive");
        State { value: state.value + delta, ..state }
      },
      | Event::ValueUpdated(value) => State { value, ..state },
      | Event::Activated => {
        assert!(!state.active, "activated twice");
        State { active: true, ..state }
      },
      | Event::Deactivated => {
        assert!(state.active, "deactivated twice");
        State { active: false, ..state }
      },
    },
  )
  .event_adapter(JsonAdapter)
  .on_persist_failure(
    SupervisorStrategy::restart_with_backoff(Duration::from_secs(1), Duration::from_secs(2), 0.0)
      .with_logging_enabled(false),
  )
  .receive_signal(move |state, signal, _| {
    let text = match signal {
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => {
        format!("RecoveryCompleted-{}", state.value)
      },
      | EffectorSignal::Actor(Signal::PostStop) => "PostStop".to_owned(),
      | _ => return Ok(false),
    };
    if let Some(probe) = &signals {
      probe.tell(text);
    }
    Ok(true)
  })
  .into_behavior()
}

fn persist_then_ack(event: Event, id: &str, reply_to: &ActorRef<Ack>) -> ReplyEffect<Event, State> {
  let answer = ack(id);
  Effect::persist(event).then_reply(reply_to.clone(), move |_| answer).into()
}

/// `EventSourcedBehaviorStashSpec.scala:126-150`.
fn active(state: &State, command: &Command) -> ReplyEffect<Event, State> {
  match command {
    | Command::Increment(id, reply_to) => persist_then_ack(Event::Incremented(1), id, reply_to),
    | Command::Deactivate(id, reply_to) => persist_then_ack(Event::Deactivated, id, reply_to),
    // It is active already.
    | Command::Activate(id, reply_to) => Effect::reply(reply_to.clone(), ack(id)).into(),
    | Command::IncrementThenThrow => Effect::persist(Event::Incremented(1))
      .then_run(|_: &State| panic_any(TestError::new("test")))
      .then_no_reply()
      .into(),
    | Command::Slow(id, latch, reply_to) => {
      let latch = latch.lock().expect("the latch");
      let _opened_or_late = latch.recv_timeout(dilated(Duration::from_secs(30)));
      Effect::reply(reply_to.clone(), ack(id)).into()
    },
    | in_both_modes => either(state, in_both_modes),
  }
}

/// `EventSourcedBehaviorStashSpec.scala:152-175`.
fn inactive(state: &State, command: &Command) -> ReplyEffect<Event, State> {
  match command {
    | Command::Increment(..) | Command::IncrementThenThrow | Command::Slow(..) => Effect::stash(),
    // It is inactive already.
    | Command::Deactivate(id, reply_to) => Effect::reply(reply_to.clone(), ack(id)).into(),
    | Command::Activate(id, reply_to) => persist_then_ack(Event::Activated, id, reply_to).then_unstash_all(),
    | in_both_modes => either(state, in_both_modes),
  }
}

/// The commands that both modes handle alike.
fn either(state: &State, command: &Command) -> ReplyEffect<Event, State> {
  match command {
    | Command::UpdateValue(id, value, reply_to) => persist_then_ack(Event::ValueUpdated(*value), id, reply_to),
    | Command::GetValue(reply_to) => Effect::reply(reply_to.clone(), *state).into(),
    | Command::Throw(id, reply_to) => {
      reply_to.tell(ack(id));
      panic_any(TestError::new("test"));
    },
    | _ => Effect::unhandled().then_no_reply().into(),
  }
}

struct Spec {
  kit: ActorTestKit,
  acks: TestProbe<Ack>,
  states: TestProbe<State>,
}

impl Spec {
  fn new() -> Self {
    let kit = chaos_test_kit("EventSourcedBehaviorStashSpec");
    let (acks, states) = (kit.create_test_probe(), kit.create_test_probe());
    Self { kit, acks, states }
  }

  fn spawn(&self, persistence_id: &str) -> Counter<'_> {
    Counter { spec: self, actor: self.kit.spawn(counter(persistence_id, None)) }
  }

  fn spawn_observed(&self, persistence_id: &str, signals: &TestProbe<String>) -> Counter<'_> {
    Counter { spec: self, actor: self.kit.spawn(counter(persistence_id, Some(signals.actor_ref().clone()))) }
  }

  fn expect_acks<I: Into<String>>(&self, ids: impl IntoIterator<Item = I>) {
    for id in ids {
      self.acks.expect_message(ack(id));
    }
  }
}

/// A running counter that answers to the probes of its spec.
struct Counter<'a> {
  spec: &'a Spec,
  actor: ActorRef<Command>,
}

impl Counter<'_> {
  fn reply_to(&self) -> ActorRef<Ack> {
    self.spec.acks.actor_ref().clone()
  }

  fn increment(&self, id: impl Into<String>) {
    self.actor.tell(Command::Increment(id.into(), self.reply_to()));
  }

  fn activate(&self, id: impl Into<String>) {
    self.actor.tell(Command::Activate(id.into(), self.reply_to()));
  }

  fn deactivate(&self, id: impl Into<String>) {
    self.actor.tell(Command::Deactivate(id.into(), self.reply_to()));
  }

  fn update_value(&self, id: impl Into<String>, value: u64) {
    self.actor.tell(Command::UpdateValue(id.into(), value, self.reply_to()));
  }

  fn get_value(&self) {
    self.actor.tell(Command::GetValue(self.spec.states.actor_ref().clone()));
  }

  fn expect_state(&self, value: u64, active: bool) {
    self.get_value();
    self.spec.states.expect_message(State { value, active });
  }

  /// Reaches the inactive mode with the value 1.
  fn increment_and_deactivate(&self) {
    self.increment("1");
    self.spec.expect_acks(["1"]);
    self.deactivate("2");
    self.spec.expect_acks(["2"]);
  }

  /// Sends the typed pill, which is a signal and waits for the commands before it. The classic one
  /// stops the actor at once.
  fn poison(&self) {
    self.actor.clone().unsafe_upcast::<PoisonPill>().tell(PoisonPill);
  }
}

/// `EventSourcedBehaviorStashSpec.scala:190-216`.
#[test]
fn stash_and_unstash() {
  let spec = Spec::new();
  let c = spec.spawn("c1");
  c.increment_and_deactivate();
  c.increment("3");
  c.increment("4");
  c.expect_state(1, false);

  c.activate("5");
  c.increment("6");
  spec.expect_acks(["5", "3", "4", "6"]);
  c.expect_state(4, true);
}

/// `EventSourcedBehaviorStashSpec.scala:218-244`.
#[test]
fn handle_mix_of_stash_persist_and_unstash() {
  let spec = Spec::new();
  let c = spec.spawn("c1");
  c.increment_and_deactivate();
  c.increment("3");
  c.increment("4");
  // This persists while inactive, with commands in the stash.
  c.update_value("5", 100);
  spec.expect_acks(["5"]);
  c.expect_state(100, false);

  c.activate("6");
  c.expect_state(102, true);
  spec.expect_acks(["6", "3", "4"]);
}

/// `EventSourcedBehaviorStashSpec.scala:246-281`.
#[test]
fn unstash_in_right_order() {
  let spec = Spec::new();
  let c = spec.spawn("c1");
  c.increment("inc-1");
  c.deactivate("deact");
  (2..=4).for_each(|n| c.increment(format!("inc-{n}")));
  c.activate("act");
  (5..=7).for_each(|n| c.increment(format!("inc-{n}")));
  c.get_value();
  let final_state = spec.states.receive_message_within(Duration::from_secs(5));

  spec.expect_acks(["inc-1", "deact", "act", "inc-2", "inc-3", "inc-4", "inc-5", "inc-6", "inc-7"]);
  assert_eq!(final_state.value, 7);
}

/// `EventSourcedBehaviorStashSpec.scala:283-395`.
#[test]
fn handle_many_stashed() {
  let spec = Spec::new();
  let c = spec.spawn("c1");
  let unhandled = spec.kit.create_unhandled_message_probe();

  (1..=100).for_each(|n| c.increment(format!("inc-1-{n}")));
  (1..=3).for_each(|n| c.deactivate(format!("deact-2-{n}")));
  for n in 1..=100 {
    if n % 10 == 0 {
      c.actor.tell(Command::Unhandled);
    }
    c.increment(format!("inc-3-{n}"));
  }
  c.get_value();
  (1..=5).for_each(|n| c.update_value(format!("upd-4-{n}"), n * 1000));
  (1..=3).for_each(|n| c.activate(format!("act-5-{n}")));
  (1..=100).for_each(|n| c.increment(format!("inc-6-{n}")));
  c.get_value();
  (6..=8).for_each(|n| c.update_value(format!("upd-7-{n}"), n * 1000));
  (1..=3).for_each(|n| c.deactivate(format!("deact-8-{n}")));
  (1..=100).for_each(|n| c.increment(format!("inc-9-{n}")));
  (1..=3).for_each(|n| c.activate(format!("act-10-{n}")));
  c.get_value();

  unhandled.receive_messages(10);
  let values: Vec<u64> = (0..3).map(|_| spec.states.receive_message_within(LONG).value).collect();

  let numbered = |name: &'static str, n: RangeInclusive<u64>| n.map(move |n| format!("{name}-{n}"));
  spec.expect_acks(numbered("inc-1", 1..=100));
  spec.expect_acks(numbered("deact-2", 1..=3));
  spec.expect_acks(numbered("upd-4", 1..=5));
  spec.expect_acks(["act-5-1"]);
  spec.expect_acks(numbered("inc-3", 1..=100));
  spec.expect_acks(numbered("act-5", 2..=3));
  spec.expect_acks(numbered("inc-6", 1..=100));
  spec.expect_acks(numbered("upd-7", 6..=8));
  spec.expect_acks(numbered("deact-8", 1..=3));
  spec.expect_acks(["act-10-1"]);
  spec.expect_acks(numbered("inc-9", 1..=100));
  spec.expect_acks(numbered("act-10", 2..=3));
  assert_eq!(values, [100, 5200, 8100]);
}

/// `EventSourcedBehaviorStashSpec.scala:397-430`.
#[test]
fn discard_user_stash_when_restarted_due_to_thrown_exception() {
  let spec = Spec::new();
  let c = spec.spawn("c1");
  c.increment_and_deactivate();
  c.increment("inc-2");
  c.increment("inc-3");
  c.expect_state(1, false);

  c.actor.tell(Command::Throw("throw".to_owned(), c.reply_to()));
  spec.expect_acks(["throw"]);
  c.increment("inc-4");
  c.expect_state(1, false);

  c.activate("act");
  c.increment("inc-5");
  // "inc-2" and "inc-3" were in the user stash, which the restart emptied.
  spec.expect_acks(["act", "inc-4", "inc-5"]);
  c.expect_state(3, true);
}

/// `EventSourcedBehaviorStashSpec.scala:432-460`.
#[test]
fn discard_internal_stash_when_restarted_due_to_thrown_exception() {
  let spec = Spec::new();
  let c = spec.spawn("c1");
  let (open, latch) = mpsc::channel();
  // The first command is slow, so that all the others wait in the mailbox behind it.
  c.actor.tell(Command::Slow("slow".to_owned(), Arc::new(Mutex::new(latch)), c.reply_to()));
  for n in 1..=10 {
    if n == 3 {
      c.actor.tell(Command::IncrementThenThrow);
    } else {
      c.increment(format!("inc-{n}"));
    }
  }
  open.send(()).expect("the counter holds the latch");
  spec.expect_acks(["slow", "inc-1", "inc-2"]);
  spec.acks.expect_no_message();

  c.increment("inc-11");
  spec.expect_acks(["inc-11"]);
  c.expect_state(4, true);
}

/// `EventSourcedBehaviorStashSpec.scala:462-478`.
#[test]
fn preserve_internal_stash_when_persist_failed() {
  let spec = Spec::new();
  let c = spec.spawn("fail-fifth-a");
  (1..=10).for_each(|n| c.increment(format!("inc-{n}")));
  spec.expect_acks((1..=10).filter(|n| *n != 5).map(|n| format!("inc-{n}")));
  c.expect_state(9, true);
}

/// `EventSourcedBehaviorStashSpec.scala:511-542`.
#[test]
fn preserve_user_stash_when_persist_failed() {
  let spec = Spec::new();
  let c = spec.spawn("fail-fifth-b");
  c.increment_and_deactivate();
  // The write of "inc-3" fails once it is unstashed.
  (2..=5).for_each(|n| c.increment(format!("inc-{n}")));
  c.expect_state(1, false);

  c.activate("act");
  c.increment("inc-6");
  // "inc-4" and "inc-5" stay in the user stash, and the unstash that was in progress goes on.
  spec.expect_acks(["act", "inc-2", "inc-4", "inc-5", "inc-6"]);
  c.expect_state(5, true);
}

/// `EventSourcedBehaviorStashSpec.scala:544-586`.
fn stash_limit(probe: ActorRef<String>) -> impl FnOnce(ActorRef<String>) -> Toggle {
  move |this| {
    EventSourcedBehavior::new(
      "stash-is-full-drop",
      false,
      move |stashing: &bool, command: &String| -> Effect<String, bool> {
        let probe = probe.clone();
        match (*stashing, command.as_str()) {
          | (false, "ping") => {
            probe.tell("pong".to_owned());
            Effect::none().into()
          },
          | (false, "start-stashing") => {
            Effect::persist(command.clone()).then_run(move |_| probe.tell("started-stashing".to_owned())).into()
          },
          | (false, other) => {
            probe.tell(other.to_owned());
            Effect::none().into()
          },
          | (true, "unstash") => {
            let this = this.clone();
            Effect::persist(command.clone())
              .then_run(move |_| this.tell("done-unstashing".to_owned()))
              .then_unstash_all()
          },
          | (true, _) => Effect::stash().into(),
        }
      },
      |_, event: &String| match event.as_str() {
        | "start-stashing" => true,
        | "unstash" => false,
        | other => panic!("unexpected event {other}"),
      },
    )
  }
}

/// The body of `EventSourcedBehaviorStashSpec.scala:588-617,619-650` for a stash of `limit` commands.
fn discard_when_full(limit: u64, configure: fn(Toggle) -> Toggle) {
  let kit = chaos_test_kit("EventSourcedBehaviorStashSpec");
  let probe = kit.create_test_probe::<String>();
  let dropped = kit.create_dropped_message_probe();
  let to = probe.actor_ref().clone();
  let c = kit.spawn(Behaviors::setup(move |ctx| configure(stash_limit(to.clone())(ctx.self_ref())).into_behavior()));
  // Recovery is over before the stash fills up.
  c.tell("ping".to_owned());
  probe.expect_message("pong".to_owned());
  // The write is over as well, so that the internal stash takes no command.
  c.tell("start-stashing".to_owned());
  probe.expect_message("started-stashing".to_owned());

  LoggingTestKit::warn("Stash buffer is full, dropping message").expect(kit.system(), || {
    (0..=limit).for_each(|n| c.tell(format!("cmd-{n}")));
    assert_eq!(dropped.receive_message().reason(), "Stash buffer is full");
  });

  // The actor still unstashes and answers.
  c.tell("unstash".to_owned());
  for n in 0..limit {
    probe.expect_message(format!("cmd-{n}"));
  }
  probe.expect_message("done-unstashing".to_owned());
  c.tell("ping".to_owned());
  probe.expect_message("pong".to_owned());
}

/// `EventSourcedBehaviorStashSpec.scala:588-617`. The original lowers `stash-capacity` to 500 in its
/// configuration (`:52`) and reads the limit from there (`:600`). fraktor reads no such setting
/// (`docs/pekko-differences/2560-stash-capacity-from-configuration.yaml`), so the default of 4096 fills up.
#[test]
fn discard_when_stash_has_reached_limit_with_default_dropped_setting() {
  discard_when_full(DEFAULT_STASH_CAPACITY, |behavior| behavior);
}

/// `EventSourcedBehaviorStashSpec.scala:619-650`.
#[test]
fn discard_when_custom_stash_buffer_has_reached_limit_with_default_dropped_setting() {
  discard_when_full(100, |behavior| behavior.with_stash_capacity(100.try_into().expect("not zero")));
}

/// `EventSourcedBehaviorStashSpec.scala:652-692`. The original sets `stash-overflow-strategy=fail` for the
/// whole system (`:657`) and a capacity of 500 (`:683`). fraktor reads neither setting
/// (`docs/pekko-differences/2560-stash-capacity-from-configuration.yaml`), so the behavior itself names the
/// strategy, and the default capacity of 4096 fills up.
#[test]
fn fail_when_stash_has_reached_limit_if_configured_to_fail() {
  let kit = chaos_test_kit("EventSourcedBehaviorStashSpec-stash-overflow-fail");
  let probe = kit.create_test_probe::<String>();
  let to = probe.actor_ref().clone();
  let behavior = EventSourcedBehavior::new(
    "stash-is-full-fail",
    String::new(),
    move |_, command: &String| -> Effect<String, String> {
      if command == "ping" {
        to.tell("pong".to_owned());
        Effect::none().into()
      } else {
        Effect::stash().into()
      }
    },
    |state, _| state,
  )
  .with_stash_overflow_failure(true);
  let c = kit.spawn(behavior.into_behavior());
  // Recovery is over.
  c.tell("ping".to_owned());
  probe.expect_message("pong".to_owned());

  LoggingTestKit::error_cause::<StashOverflowError>().expect(kit.system(), || {
    (0..=DEFAULT_STASH_CAPACITY).for_each(|n| c.tell(format!("cmd-{n}")));
    probe.expect_terminated_within(&c, LONG);
  });
}

/// `EventSourcedBehaviorStashSpec.scala:694-710`.
#[test]
fn stop_from_poison_pill_even_though_user_stash_is_not_empty() {
  let spec = Spec::new();
  let c = spec.spawn("c1");
  c.increment_and_deactivate();
  c.increment("3");
  c.increment("4");
  c.poison();
  spec.acks.expect_terminated(&c.actor);
}

/// `EventSourcedBehaviorStashSpec.scala:712-741`.
#[test]
fn stop_from_poison_pill_after_unstashing_completed() {
  let spec = Spec::new();
  let c = spec.spawn("c1");
  c.increment_and_deactivate();
  c.increment("3");
  c.increment("4");
  // The unstash starts before the pill arrives.
  c.activate("5");
  c.poison();
  c.increment("6");

  spec.expect_acks(["5", "3", "4"]);
  spec.acks.expect_terminated(&c.actor);
  // The actor had stopped before "6".
  spec.acks.expect_no_message_within(dilated(Duration::from_millis(100)));
}

/// `EventSourcedBehaviorStashSpec.scala:743-790`.
#[test]
fn stop_from_poison_pill_after_recovery_completed() {
  let spec = Spec::new();
  let c = spec.spawn("c1");
  (1..=3).for_each(|n| c.increment(n.to_string()));
  spec.expect_acks(["1", "2", "3"]);
  let signals = spec.kit.create_test_probe::<String>();
  let expect = |signal: &str| signals.expect_message(signal.to_owned());
  let expect_no_ack = || spec.acks.expect_no_message_within(dilated(Duration::from_millis(20)));

  // The pill most likely arrives while the actor waits for its permit.
  let c2 = spec.spawn_observed("c1", &signals);
  c2.poison();
  expect("RecoveryCompleted-3");
  expect("PostStop");

  // The pill arrives slightly later.
  let c3 = spec.spawn_observed("c1", &signals);
  thread::sleep(dilated(Duration::from_millis(1)));
  c3.poison();
  c3.increment("4");
  expect("RecoveryCompleted-3");
  expect("PostStop");
  expect_no_ack();

  // The pill arrives at a running actor.
  let c4 = spec.spawn_observed("c1", &signals);
  expect("RecoveryCompleted-3");
  c4.poison();
  c4.increment("4");
  expect("PostStop");
  expect_no_ack();

  // The pill most likely arrives during a write.
  let c5 = spec.spawn_observed("c1", &signals);
  expect("RecoveryCompleted-3");
  c5.increment("4");
  c5.increment("5");
  c5.poison();
  c5.increment("6");
  spec.expect_acks(["4", "5"]);
  expect("PostStop");
  expect_no_ack();
}
