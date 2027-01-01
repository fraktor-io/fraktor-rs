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

//! The calls of the model, each on a real owner.

use std::{any::Any, cell::RefCell, mem, rc::Rc, sync::mpsc, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext as ClassicActorContext, Props},
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_testkit::{
  fraktorspec::FraktorSpec, test_actor_ref::TestActorRef, test_actors::EchoActor, test_kit::TestProbe as ClassicProbe,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{
    effect::{AskInitiated, Effect, MessageAdapter},
    BehaviorTestKit, ReplyInbox, TestInbox,
  },
  test_probe::TestProbe,
  FishingOutcome,
};
use serde::{Deserialize, Serialize};

use crate::test_kit_queue_drop::{Notes, Value};

const SECOND: Duration = Duration::from_secs(1);
/// The value that the test gives a call, or that a mapping makes. Those that wait have smaller numbers.
const BROUGHT: usize = 9;

/// A call that fails while it holds values. The names are those of the model.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
pub(super) enum Call {
  InboxFindsOther,
  ReplyIsOther,
  ReplyIsUnexpected,
  ProbeFindsOther,
  ProbeFindsMessage,
  FisherFails,
  FishingTimesOut,
  ProbeReceivesTooFew,
  ClassicProbeReceivesTooFew,
  AskIsOver,
  AnswerHasOtherType,
  AnswerMapsToOtherType,
  InputHasOtherType,
  InputMapsToOtherType,
  AdapterRefusesOther,
  ChildKeepsOtherType,
  ActorHasStopped,
  ActorIsBusy,
  SystemIsGone,
}

impl Call {
  /// How the message begins that the call fails with while `waiting` values wait for it.
  pub(super) fn message(self, waiting: usize) -> &'static str {
    match (self, waiting) {
      | (Self::InboxFindsOther, 0) => "expected message: Value { id: 9",
      | (Self::InboxFindsOther, _) => "expected: Value { id: 9",
      | (Self::ReplyIsOther, 0) => "polling on an empty inbox: ",
      | (Self::ReplyIsOther, _) => "Expected Value { id: 9",
      | (Self::ReplyIsUnexpected, _) => "Expected no reply, but Value { id: 0",
      | (Self::ProbeFindsOther, 0) => "timeout (0ns) during expectMessage while waiting for Value { id: 9",
      | (Self::ProbeFindsOther, _) => "expected Value { id: 9",
      | (Self::ProbeFindsMessage, _) => "Received unexpected message Value { id: 0",
      | (Self::FisherFails, _) => "no such message, hint: ",
      | (Self::FishingTimesOut, _) => "timeout (0ns) during fishForMessage, seen messages [",
      | (Self::ProbeReceivesTooFew | Self::ClassicProbeReceivesTooFew, 0) => {
        "timeout (0ns) while expecting 3 messages (got 0)"
      },
      | (Self::ProbeReceivesTooFew | Self::ClassicProbeReceivesTooFew, 1) => {
        "timeout (0ns) while expecting 3 messages (got 1)"
      },
      | (Self::ProbeReceivesTooFew | Self::ClassicProbeReceivesTooFew, _) => {
        "timeout (0ns) while expecting 3 messages (got 2)"
      },
      | (Self::AskIsOver, _) => "Can only complete the ask once",
      | (Self::AnswerHasOtherType, _) => "assertion `left == right` failed: ask expects response type u32, got ",
      | (Self::AnswerMapsToOtherType, _) => "ask produced a message of another type (expected u32)",
      | (Self::InputHasOtherType, _) => "message adapter expects u32, got ",
      | (Self::InputMapsToOtherType, _) => "message adapter produced a message of another type (expected u32)",
      | (Self::AdapterRefusesOther, _) => {
        "actor ref fraktor://StubbedActorContext/user/testkit/$a-adapter does not accept"
      },
      | (Self::ChildKeepsOtherType, _) => "Actor[fraktor://StubbedActorContext/user/testkit/child#",
      | (Self::ActorHasStopped, _) => "underlying actor is terminated",
      | (Self::ActorIsBusy, _) => "cannot receive directly while the actor cell is outside its mailbox",
      | (Self::SystemIsGone, _) => "the actor system ",
    }
  }

  /// Sets the owner up, with `waiting` values that wait for the call.
  pub(super) fn prepare(self, notes: &Notes, waiting: usize) -> Scene {
    let brought = {
      let notes = notes.clone();
      move || notes.value(BROUGHT)
    };
    match self {
      | Self::InboxFindsOther => Scene::new(inbox(notes, waiting), move |inbox| {
        inbox.expect_message(brought());
      }),
      | Self::ReplyIsOther => {
        Scene::new(Some(replies(notes, waiting)), move |replies| taken(replies).expect_reply(brought()))
      },
      | Self::ReplyIsUnexpected => Scene::new(Some(replies(notes, waiting)), |replies| {
        taken(replies).expect_no_reply();
      }),
      | Self::ProbeFindsOther => Scene::new(probe(notes, waiting), move |(_, probe)| {
        drop(probe.expect_message_within(Duration::ZERO, brought()));
      }),
      | Self::ProbeFindsMessage => {
        Scene::new(probe(notes, waiting), |(_, probe)| probe.expect_no_message_within(Duration::ZERO))
      },
      | Self::FisherFails => Scene::new(probe(notes, waiting), move |(_, probe)| {
        let mut left = waiting;
        drop(probe.fish_for_message(Duration::ZERO, "", |_| {
          left -= 1;
          if left == 0 {
            FishingOutcome::Fail("no such message".to_owned())
          } else {
            FishingOutcome::Continue
          }
        }));
      }),
      | Self::FishingTimesOut => Scene::new(probe(notes, waiting), |(_, probe)| {
        drop(probe.fish_for_message(Duration::ZERO, "", |_| FishingOutcome::Continue));
      }),
      | Self::ProbeReceivesTooFew => {
        Scene::new(probe(notes, waiting), |(_, probe)| drop(probe.receive_messages_within(3, Duration::ZERO)))
      },
      | Self::ClassicProbeReceivesTooFew => {
        Scene::new(classic_probe(notes, waiting), |(_, probe)| drop(probe.receive_n(3, Duration::ZERO)))
      },
      | Self::AskIsOver => Scene::new(answered(), move |(kit, ask)| ask.respond_with(kit, brought())),
      | Self::AnswerHasOtherType => Scene::new(asking(), move |(_, ask)| {
        ask.adapt_response(brought());
      }),
      | Self::AnswerMapsToOtherType => Scene::new(asking_inside(notes), |ask| {
        ask.adapt_response(1_u32);
      }),
      | Self::InputHasOtherType => Scene::new(adapting(), move |adapter| {
        adapter.adapt(brought());
      }),
      | Self::InputMapsToOtherType => Scene::new(adapting_inside(notes), |adapter| {
        adapter.adapt(1_u32);
      }),
      | Self::AdapterRefusesOther => {
        Scene::new(adapter_ref(), move |(_, adapter)| adapter.unsafe_upcast::<Value>().tell(brought()))
      },
      | Self::ChildKeepsOtherType => Scene::new(parent(notes, waiting), |kit| {
        let child = kit.child_inbox_named::<u32>("child").actor_ref().clone();
        kit.child_test_kit(&child);
      }),
      | Self::ActorHasStopped => Scene::new(stopped_actor(), move |(_, actor)| actor.receive(brought())),
      | Self::ActorIsBusy => Scene::new(busy_actor(notes), |_| {
        BUSY.with_borrow(|actor| actor.as_ref().expect("the actor is there").receive(1_u32));
      }),
      | Self::SystemIsGone => Scene::new(orphan(), move |actor| actor.receive(brought())),
    }
  }
}

/// A call, and the owner that is still there when the call has failed.
pub(super) struct Scene {
  pub(super) owner: Box<dyn Any>,
  pub(super) call: Box<dyn FnOnce()>,
}

impl Scene {
  fn new<O: 'static>(owner: O, call: impl FnOnce(&mut O) + 'static) -> Self {
    let owner = Rc::new(RefCell::new(owner));
    let used = Rc::clone(&owner);
    Self { owner: Box::new(owner), call: Box::new(move || call(&mut used.borrow_mut())) }
  }
}

fn inbox(notes: &Notes, waiting: usize) -> TestInbox<Value> {
  let inbox = TestInbox::new();
  (0..waiting).for_each(|id| inbox.actor_ref().tell(notes.value(id)));
  inbox
}

/// The inbox of an ask that the behavior answers `waiting` times.
fn replies(notes: &Notes, waiting: usize) -> ReplyInbox<Value> {
  let notes = notes.clone();
  let mut kit =
    BehaviorTestKit::<ActorRef<Value>>::new(Behaviors::receive_message(move |reply_to: ActorRef<Value>| {
      (0..waiting).for_each(|id| reply_to.tell(notes.value(id)));
      Behaviors::same()
    }));
  kit.run_ask(|reply_to| reply_to)
}

fn taken(replies: &mut Option<ReplyInbox<Value>>) -> ReplyInbox<Value> {
  mem::take(replies).expect("the scene makes one call")
}

fn probe(notes: &Notes, waiting: usize) -> (ActorTestKit, TestProbe<Value>) {
  let kit = ActorTestKit::new("AssertionMessageDrop");
  let probe = kit.create_test_probe::<Value>();
  (0..waiting).for_each(|id| probe.actor_ref().tell(notes.value(id)));
  kit.system().classic().downgrade().run_until_idle();
  (kit, probe)
}

fn classic_probe(notes: &Notes, waiting: usize) -> (FraktorSpec, ClassicProbe) {
  let mut spec = FraktorSpec::new("AssertionMessageDrop");
  let probe = ClassicProbe::new(spec.system_mut());
  let target = probe.ref_handle();
  (0..waiting).for_each(|id| target.tell(notes.value(id), target.no_sender()));
  spec.system().downgrade().run_until_idle();
  (spec, probe)
}

/// A behavior that watches `waiting` actors as it starts, each with a value.
fn watching_behavior(notes: &Notes, waiting: usize) -> Behavior<Value> {
  let notes = notes.clone();
  Behaviors::setup(move |context: &mut dyn ActorContext<Value>| {
    for id in 0..waiting {
      context.watch_with(&TestInbox::<u32>::named("watched").actor_ref().clone(), notes.value(id));
    }
    Behaviors::empty()
  })
}

fn ask_in(kit: &mut BehaviorTestKit<u32>) -> AskInitiated<u32> {
  kit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  })
}

/// A kit whose behavior has asked for a number.
fn asking() -> (BehaviorTestKit<u32>, AskInitiated<u32>) {
  let mut kit = BehaviorTestKit::new(Behaviors::setup(|context: &mut dyn ActorContext<u32>| {
    let target = TestInbox::<u32>::named("asked").actor_ref().clone();
    context.ask(&target, SECOND, |_: ActorRef<u32>| 1, |answer| answer.unwrap_or_default());
    Behaviors::empty()
  }));
  let ask = ask_in(&mut kit);
  (kit, ask)
}

/// A kit whose behavior has asked for a value, and has got one that does not panic.
fn answered() -> (BehaviorTestKit<u32>, AskInitiated<u32>) {
  let mut kit = BehaviorTestKit::new(Behaviors::setup(|context: &mut dyn ActorContext<u32>| {
    let target = TestInbox::<u32>::named("asked").actor_ref().clone();
    context.ask(&target, SECOND, |_: ActorRef<Value>| 1, |answer| u32::from(answer.is_ok()));
    Behaviors::empty()
  }));
  let ask = ask_in(&mut kit);
  let first = Notes::default().value(0);
  first.disarm();
  ask.respond_with(&mut kit, first);
  (kit, ask)
}

/// A kit for numbers around a behavior for values, which has run `act`.
fn around(act: impl Fn(&mut dyn ActorContext<Value>) + Send + Sync + 'static) -> BehaviorTestKit<u32> {
  let inner = Behaviors::receive(move |context: &mut dyn ActorContext<Value>, _start: Value| {
    act(context);
    Behaviors::same()
  });
  let mut kit = BehaviorTestKit::new(inner.transform_messages(|_: u32| {
    let start = Notes::default().value(0);
    start.disarm();
    Some(start)
  }));
  kit.run(1);
  kit
}

/// An ask whose answers become values, as an effect of a kit for numbers.
fn asking_inside(notes: &Notes) -> AskInitiated<u32> {
  let notes = notes.clone();
  let mut kit = around(move |context| {
    let notes = notes.clone();
    let target = TestInbox::<u32>::named("asked").actor_ref().clone();
    context.ask(&target, SECOND, |_: ActorRef<u32>| 1, move |_| notes.value(BROUGHT));
  });
  ask_in(&mut kit)
}

fn adapter_in(kit: &mut BehaviorTestKit<u32>) -> MessageAdapter<u32> {
  kit.expect_effect_matching(|effect| match effect {
    | Effect::MessageAdapter(adapter) => Some(adapter.clone()),
    | _ => None,
  })
}

/// An adapter for numbers.
fn adapting() -> MessageAdapter<u32> {
  let mut kit = BehaviorTestKit::new(Behaviors::setup(|context: &mut dyn ActorContext<u32>| {
    context.message_adapter(|number: u32| number);
    Behaviors::empty()
  }));
  adapter_in(&mut kit)
}

/// An adapter that makes values of numbers, as an effect of a kit for numbers.
fn adapting_inside(notes: &Notes) -> MessageAdapter<u32> {
  let notes = notes.clone();
  let mut kit = around(move |context| {
    let notes = notes.clone();
    context.message_adapter(move |_: u32| notes.value(BROUGHT));
  });
  adapter_in(&mut kit)
}

/// A kit, and the reference of its adapter for numbers.
fn adapter_ref() -> (BehaviorTestKit<u32>, ActorRef<u32>) {
  let (sender, adapters) = mpsc::channel();
  let kit = BehaviorTestKit::new(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
    sender.send(context.message_adapter(|number: u32| number)).expect("the test waits for the adapter");
    Behaviors::empty()
  }));
  let adapter = adapters.recv().expect("the behavior has started");
  (kit, adapter)
}

/// A kit whose behavior has a child for numbers. The behavior in it takes values, and has watched `waiting`
/// actors, each with a value.
fn parent(notes: &Notes, waiting: usize) -> BehaviorTestKit<u32> {
  let notes = notes.clone();
  BehaviorTestKit::new(Behaviors::setup(move |context: &mut dyn ActorContext<u32>| {
    context.spawn(watching_behavior(&notes, waiting).transform_messages(|_: u32| None), "child");
    Behaviors::empty()
  }))
}

fn stopped_actor() -> (FraktorSpec, TestActorRef) {
  let mut spec = FraktorSpec::new("AssertionMessageDrop");
  let actor = TestActorRef::from_props(spec.system_mut(), EchoActor::props());
  spec.terminate();
  (spec, actor)
}

/// An actor that has outlived its system.
fn orphan() -> TestActorRef {
  let mut spec = FraktorSpec::new("AssertionMessageDrop");
  TestActorRef::from_props(spec.system_mut(), EchoActor::props())
}

thread_local! {
  /// The actor that receives while it runs.
  static BUSY: RefCell<Option<TestActorRef>> = const { RefCell::new(None) };
}

/// Hands itself a value while it handles a message.
struct Reentering(Notes);

impl Actor for Reentering {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let value = self.0.value(BROUGHT);
    BUSY.with_borrow(|actor| actor.as_ref().expect("the actor is there").receive(value));
    Ok(())
  }
}

fn busy_actor(notes: &Notes) -> FraktorSpec {
  let mut spec = FraktorSpec::new("AssertionMessageDrop");
  let notes = notes.clone();
  BUSY.set(Some(TestActorRef::from_props(spec.system_mut(), Props::new(move || Reentering(notes.clone())))));
  spec
}
