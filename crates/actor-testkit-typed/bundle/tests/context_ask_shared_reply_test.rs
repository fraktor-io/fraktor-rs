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

//! What a typed ask makes of a reply that somebody else still holds (#3872).
//!
//! Pekko's `askWithStatus` matches on the reply (`ActorContextImpl.scala:236-243`), and the JVM lets
//! any number of holders share it. Only a value of another type fails in the asker, with a
//! `ClassCastException` that becomes a `MessageAdaptionFailure` (`ActorAdapter.scala:202-222`).

use std::{error::Error, fmt::Debug, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef as ClassicActorRef,
  message::Message,
  pattern::{ErrorMessage, StatusAskError, StatusReply, StatusReplyAck},
};
use fraktor_actor_typed_kernel::{
  actor_ref::{ActorRef, ActorRefResolver},
  adapter::classic::ClassicActorRefOps,
  behavior::{Behaviors, Signal},
  context::ActorContext,
  pattern::AskPattern,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, TestError};

type Failure = Arc<dyn Error + Send + Sync>;

const STILL_SHARED: &str = "failure: ask response payload is still shared and cannot be moved out by value";
const ADAPTION_FAILURE: &str = "adaption failure: ask response type mismatch";

fn told<Res: Debug>(result: Result<Res, Failure>) -> String {
  match result {
    | Ok(value) => format!("value: {value:?}"),
    | Err(failure) if failure.is::<TestError>() => format!("the error of the reply: {failure}"),
    | Err(failure) => format!("failure: {failure}"),
  }
}

/// An actor that asks once.
struct Asker {
  reply_to: ClassicActorRef,
  seen: TestProbe<String>,
}

impl Asker {
  /// Starts an actor that sends the address for the reply to the target that `ask` gets.
  fn start<Reply: Send + 'static>(
    kit: &ActorTestKit,
    ask: fn(&mut dyn ActorContext<String>, &ActorRef<ActorRef<Reply>>, Duration),
  ) -> Self {
    let target = kit.create_test_probe::<ActorRef<Reply>>();
    let seen = kit.create_test_probe::<String>();
    let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
    let (asked, report) = (target.actor_ref().clone(), seen.actor_ref().clone());
    kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<String>| {
      ask(ctx, &asked, timeout);
      let (outcomes, signals) = (report.clone(), report.clone());
      Behaviors::receive_with_signal(
        move |_, outcome| {
          outcomes.tell(outcome);
          Behaviors::same()
        },
        move |_, signal| match signal {
          | Signal::MessageAdaptionFailure(failure) => {
            signals.tell(format!("adaption failure: {}", failure.exception()));
            Behaviors::same()
          },
          | _ => Behaviors::unhandled(),
        },
      )
    }));
    let reply_to = target.receive_message().classic_ref().expect("the reply reference of the kernel");
    Self { reply_to, seen }
  }

  /// Starts an actor that expects a `Res` with a status.
  fn with_status<Res: Debug + Send + 'static>(kit: &ActorTestKit) -> Self {
    Self::start::<StatusReply<Res>>(kit, |ctx, target, timeout| {
      ctx.ask_with_status(target, timeout, |reply_to| reply_to, told::<Res>);
    })
  }

  fn tell(&self, reply: Message) {
    self.reply_to.tell(reply, self.reply_to.no_sender());
  }

  /// Tells the reply, and returns what the asker got.
  fn outcome(&self, reply: Message) -> String {
    self.tell(reply);
    self.seen.receive_message()
  }
}

/// What an actor that expects a `Res` with a status gets for `reply`, while the test holds it too.
fn shared<Res: Debug + Send + 'static>(kit: &ActorTestKit, reply: Message) -> String {
  let held = reply.clone();
  let outcome = Asker::with_status::<Res>(kit).outcome(reply);
  drop(held);
  outcome
}

#[test]
fn a_shared_value_is_a_failure_of_the_ask_and_no_adaption_failure() {
  let kit = ActorTestKit::new("AskSharedValue");

  assert_eq!(shared::<u32>(&kit, Message::new(StatusReply::success(Message::new(42_u32)))), STILL_SHARED);
  assert_eq!(shared::<u32>(&kit, Message::new(StatusReply::success(42_u32))), STILL_SHARED);

  let value = Message::new(42_u32);
  let reply = Message::new(StatusReply::success(value.clone()));
  assert_eq!(Asker::with_status::<u32>(&kit).outcome(reply), STILL_SHARED);
  assert_eq!(value.downcast_ref::<u32>(), Some(&42), "the other holder keeps its value");
}

#[test]
fn a_value_that_nobody_else_holds_is_the_outcome() {
  let kit = ActorTestKit::new("AskOwnValue");
  for reply in [Message::new(StatusReply::success(Message::new(42_u32))), Message::new(StatusReply::success(42_u32))] {
    assert_eq!(Asker::with_status::<u32>(&kit).outcome(reply), "value: 42");
  }
}

#[test]
fn a_shared_acknowledgement_is_the_outcome_in_either_of_its_types() {
  let kit = ActorTestKit::new("AskSharedAck");
  for reply in [Message::new(StatusReply::ack()), Message::new(StatusReply::success(Message::new(StatusReplyAck)))] {
    assert_eq!(shared::<StatusReplyAck>(&kit, reply), "value: StatusReplyAck");
  }
}

#[test]
fn a_shared_error_is_the_error_of_the_reply() {
  let kit = ActorTestKit::new("AskSharedError");
  for reply in [
    Message::new(StatusReply::<Message>::error(TestError::new("boho"))),
    Message::new(StatusReply::<u32>::error(TestError::new("boho"))),
  ] {
    assert_eq!(shared::<u32>(&kit, reply), "the error of the reply: boho");
  }
  let reply = Message::new(StatusReply::<StatusReplyAck>::error(TestError::new("boho")));
  assert_eq!(shared::<StatusReplyAck>(&kit, reply), "the error of the reply: boho");
}

/// A `Message` can always be handed on, so an asker that expects one gets it.
#[test]
fn a_shared_message_is_the_outcome_for_an_asker_that_expects_a_message() {
  let kit = ActorTestKit::new("AskSharedMessage");
  let asker = Asker::start::<StatusReply<Message>>(&kit, |ctx, target, timeout| {
    let value = |result: Result<Message, Failure>| told(result.map(|value| value.downcast_ref::<u32>().copied()));
    ctx.ask_with_status(target, timeout, |reply_to| reply_to, value);
  });
  let reply = Message::new(StatusReply::success(Message::new(42_u32)));
  let held = reply.clone();
  assert_eq!(asker.outcome(reply), "value: Some(42)");
  drop(held);
}

#[test]
fn a_reply_of_another_type_is_an_adaption_failure_shared_or_not() {
  let kit = ActorTestKit::new("AskAnotherType");
  let another = [
    || Message::new(StatusReply::success(Message::new("woho".to_owned()))),
    || Message::new(StatusReply::success("woho".to_owned())),
    || Message::new(StatusReply::ack()),
    || Message::new(42_u32),
  ];
  for reply in another {
    assert_eq!(Asker::with_status::<u32>(&kit).outcome(reply()), ADAPTION_FAILURE);
    assert_eq!(shared::<u32>(&kit, reply()), ADAPTION_FAILURE);
  }
}

/// A typed reply lies in an envelope that hands it out once. A classic actor that passes it on to two
/// askers gives the second one an empty envelope of the right type.
#[test]
fn a_typed_reply_that_another_asker_took_is_no_adaption_failure() {
  let kit = ActorTestKit::new("AskTakenReply");
  let askers = [Asker::with_status::<u32>(&kit), Asker::with_status::<u32>(&kit)];
  let addresses = [askers[0].reply_to.clone(), askers[1].reply_to.clone()];
  let relay = kit.system().classic().downgrade().function_ref("relay", move |_, message: Message| {
    for address in &addresses {
      address.tell(message.clone(), address.no_sender());
    }
  });
  let resolver = ActorRefResolver::get(kit.system());
  let relay = resolver.to_serialization_format(&relay.to_typed::<StatusReply<u32>>());
  resolver.resolve_actor_ref::<StatusReply<u32>>(&relay).tell(StatusReply::success(42));

  let [first, second] = askers.map(|asker| asker.seen.receive_message());
  assert_eq!([first.as_str(), second.as_str()], ["value: 42", STILL_SHARED]);
}

#[test]
fn a_plain_ask_tells_a_shared_reply_from_one_of_another_type() {
  let kit = ActorTestKit::new("AskPlainShared");
  let ask = || {
    Asker::start::<u32>(&kit, |ctx, target, timeout| {
      ctx.ask(target, timeout, |reply_to| reply_to, told::<u32>);
    })
  };
  let (value, text) = (Message::new(42_u32), Message::new("woho".to_owned()));
  assert_eq!(ask().outcome(value.clone()), STILL_SHARED);
  assert_eq!(ask().outcome(text.clone()), ADAPTION_FAILURE);
  assert!(value.is::<u32>() && text.is::<String>(), "the test holds both replies until here");
  assert_eq!(ask().outcome(Message::new(42_u32)), "value: 42");
}

/// The standalone ask clones the value, so a shared reply is as good as any other.
#[test]
fn a_standalone_ask_reads_a_shared_reply() {
  let kit = ActorTestKit::new("AskPatternShared");
  let settings = kit.test_kit_settings();
  let patience = settings.dilated(Duration::from_secs(3));
  let ask = |reply: &Message| {
    let target = kit.create_test_probe::<ActorRef<StatusReply<u32>>>();
    let scheduler = kit.system().scheduler();
    let answer = AskPattern::ask_with_status(target.actor_ref(), patience, scheduler.as_ref(), |reply_to| reply_to);
    let reply_to = target.receive_message().classic_ref().expect("the reply reference of the kernel");
    reply_to.tell(reply.clone(), reply_to.no_sender());
    answer.try_await_result(patience)
  };
  for reply in [Message::new(StatusReply::success(Message::new(42_u32))), Message::new(StatusReply::success(42_u32))] {
    assert!(matches!(ask(&reply), Ok(42)));
  }
  let failed = Message::new(StatusReply::<Message>::error_message("boho"));
  assert!(matches!(ask(&failed), Err(StatusAskError::Reply(error)) if error.is::<ErrorMessage>()));
  let another = Message::new(StatusReply::success(Message::new("woho")));
  assert!(matches!(ask(&another), Err(StatusAskError::Ask(_))));
}
