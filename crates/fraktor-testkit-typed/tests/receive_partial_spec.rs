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

//! Ported from Pekko's `ReceivePartialSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ReceivePartialSpec.scala`).
//!
//! A Scala partial function is a function that returns
//! [`PartialReceive::Unhandled`] where the original's is not defined.

use std::{any::Any, sync::mpsc, thread, time::Duration};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, behavior_test_kit::BehaviorTestKit};

#[derive(Clone, Debug, PartialEq)]
enum Command {
  Command1,
  Command2,
}

/// A message that is not `Clone`, so only the actor's own copy can reach
/// the event stream.
#[derive(Debug, PartialEq)]
enum Request {
  Handle,
  Decline(usize),
}

fn handle_only(request: Request) -> PartialReceive<Request> {
  match request {
    | Request::Handle => PartialReceive::Handled(Behaviors::same()),
    | declined => PartialReceive::Unhandled(declined),
  }
}

fn declining_behaviors() -> [(&'static str, Behavior<Request>); 5] {
  [
    ("empty", Behaviors::empty()),
    ("receive_partial", Behaviors::receive_partial(|_, request| handle_only(request))),
    ("try_receive_partial", Behaviors::try_receive_partial(|_, request| Ok(handle_only(request)))),
    ("receive_message_partial", Behaviors::receive_message_partial(handle_only)),
    ("try_receive_message_partial", Behaviors::try_receive_message_partial(|request| Ok(handle_only(request)))),
  ]
}

#[test]
fn an_unhandled_message_event_must_carry_the_message_each_declining_behavior_leaves() {
  let kit = ActorTestKit::new("ReceivePartialSpec");
  let unhandled = kit.create_unhandled_message_probe();
  let carried: Vec<_> = declining_behaviors()
    .into_iter()
    .enumerate()
    .map(|(index, (name, behavior))| {
      kit.spawn(behavior).tell(Request::Decline(index));
      let event = unhandled.receive_message();
      assert_eq!(event.with_message::<Box<dyn Any + Send>, _>(|_| ()), None);
      (name, event.with_message::<Request, _>(|request| *request == Request::Decline(index)))
    })
    .collect();

  assert!(
    carried.iter().all(|(_, carried)| *carried == Some(true)),
    "each behavior publishes the very message it left unhandled: {carried:?}"
  );

  for (_, behavior) in declining_behaviors().into_iter().filter(|(name, _)| *name != "empty") {
    kit.spawn(behavior).tell(Request::Handle);
  }
  unhandled.expect_no_message();
}

#[test]
fn a_behavior_test_kit_must_see_the_unhandled_behavior_for_a_message_given_back() {
  for (name, behavior) in declining_behaviors() {
    let mut testkit = BehaviorTestKit::new(behavior);

    testkit.run(Request::Decline(0));

    assert!(testkit.returned_behavior().is_unhandled(), "{name} returns unhandled");
  }
}

#[test]
fn an_immutable_partial_must_correctly_install_the_receive_message_handler() {
  let kit = ActorTestKit::new("ReceivePartialSpec");
  let probe = kit.create_test_probe_named::<Command>("probe");
  let reply = probe.actor_ref().clone();
  let behavior = Behaviors::receive_message_partial(move |command: Command| match command {
    | Command::Command2 => {
      reply.tell(Command::Command2);
      PartialReceive::Handled(Behaviors::same())
    },
    | other => PartialReceive::Unhandled(other),
  });
  let actor = kit.spawn(behavior);

  actor.tell(Command::Command1);
  probe.expect_no_message();

  actor.tell(Command::Command2);
  probe.expect_message(Command::Command2);
}

#[test]
fn an_immutable_partial_must_correctly_install_the_receive_handler() {
  let kit = ActorTestKit::new("ReceivePartialSpec");
  let probe = kit.create_test_probe_named::<Command>("probe");
  let reply = probe.actor_ref().clone();
  let behavior = Behaviors::receive_partial(move |_, command: Command| match command {
    | Command::Command2 => {
      reply.tell(Command::Command2);
      PartialReceive::Handled(Behaviors::same())
    },
    | other => PartialReceive::Unhandled(other),
  });
  let actor = kit.spawn(behavior);

  actor.tell(Command::Command1);
  probe.expect_no_message();

  actor.tell(Command::Command2);
  probe.expect_message(Command::Command2);
}

struct PassThroughInterceptor;

impl BehaviorInterceptor<Request> for PassThroughInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Request>,
    message: Request,
    target: &ReceiveTarget<'_, Request>,
  ) -> Result<PartialReceive<Request>, ActorError> {
    target.apply(ctx, message)
  }
}

#[test]
fn an_unhandled_message_event_must_carry_the_message_an_intercepted_declining_behavior_leaves() {
  type Wrap = fn(Behavior<Request>) -> Behavior<Request>;

  let kit = ActorTestKit::new("ReceivePartialSpecIntercepted");
  let unhandled = kit.create_unhandled_message_probe();

  let wrappers: [(&str, Wrap); 5] = [
    ("pass through", |behavior| Behaviors::intercept(|| PassThroughInterceptor, behavior)),
    ("restart", |behavior| Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::restart())),
    ("stacked", |behavior| {
      Behaviors::intercept(
        || PassThroughInterceptor,
        Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::restart()),
      )
    }),
    ("resume", |behavior| Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::resume())),
    ("stop", |behavior| Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::stop())),
  ];
  let mut id = 0;
  for (label, wrap) in wrappers {
    for (name, behavior) in declining_behaviors() {
      let actor = kit.spawn(wrap(behavior));
      if name != "empty" {
        actor.tell(Request::Handle);
      }
      id += 1;
      actor.tell(Request::Decline(id));
      let event = unhandled.receive_message();
      assert_eq!(
        event.with_message::<Request, _>(|request| *request == Request::Decline(id)),
        Some(true),
        "{label} / {name}"
      );
    }
  }
  let rewritten = Behaviors::empty::<Request>().transform_messages(|_: Request| Some(Request::Decline(77)));
  kit.spawn(rewritten).tell(Request::Decline(76));
  let event = unhandled.receive_message();
  assert_eq!(event.with_message::<Request, _>(|request| *request == Request::Decline(77)), Some(true));
  unhandled.expect_no_message();
}

#[test]
fn interception_must_not_reconstruct_consumed_or_converted_messages() {
  let kit = ActorTestKit::new("ConsumedOrConverted");
  let unhandled = kit.create_unhandled_message_probe();

  for (case, request) in
    [("handle", Request::Handle), ("decline-0", Request::Decline(0)), ("decline-17", Request::Decline(17))]
  {
    let consumed = Behaviors::receive_message(|_: Request| Behaviors::unhandled());
    kit.spawn(Behaviors::intercept(|| PassThroughInterceptor, consumed)).tell(request);
    let event = unhandled.receive_message();
    assert_eq!(event.with_message::<Request, _>(|_| ()), None, "consumed {case} must stay empty");
  }

  for (request, mapped) in
    [(Request::Handle, 0_usize), (Request::Decline(17), 42_usize), (Request::Decline(99), 100_usize)]
  {
    let converted = Behaviors::empty::<usize>().transform_messages(move |_: Request| Some(mapped));
    kit.spawn(converted).tell(request);
    let event = unhandled.receive_message();
    assert_eq!(event.with_message::<Request, _>(|_| ()), None, "converted {mapped} must not carry Request");
    assert_eq!(event.with_message::<usize, _>(|_| ()), None, "converted {mapped} must not carry usize");
  }

  unhandled.expect_no_message();
}

#[test]
fn an_unhandled_message_event_must_carry_the_message_declined_on_unsafe_upcast_path() {
  let kit = ActorTestKit::new("ReceivePartialSpec");
  let unhandled = kit.create_unhandled_message_probe();
  let carried: Vec<_> = declining_behaviors()
    .into_iter()
    .enumerate()
    .map(|(index, (name, behavior))| {
      kit.spawn(behavior).unsafe_upcast::<Request>().tell(Request::Decline(index));
      let event = unhandled.receive_message();
      assert_eq!(event.with_message::<Box<dyn Any + Send>, _>(|_| ()), None);
      (name, event.with_message::<Request, _>(|request| *request == Request::Decline(index)))
    })
    .collect();

  assert!(
    carried.iter().all(|(_, carried)| *carried == Some(true)),
    "each declining behavior preserves payload on unsafe_upcast path: {carried:?}"
  );

  for (_, behavior) in declining_behaviors().into_iter().filter(|(name, _)| *name != "empty") {
    kit.spawn(behavior).unsafe_upcast::<Request>().tell(Request::Handle);
  }
  unhandled.expect_no_message();
}

#[test]
fn an_unhandled_message_event_must_carry_the_message_declined_from_message_adapter() {
  let kit = ActorTestKit::new("ReceivePartialSpec");
  let unhandled = kit.create_unhandled_message_probe();
  let carried: Vec<_> = declining_behaviors()
    .into_iter()
    .enumerate()
    .map(|(index, (name, behavior))| {
      let adapter_probe = kit.create_test_probe::<ActorRef<usize>>();
      let reply = adapter_probe.actor_ref().clone();
      let setup = Behaviors::setup(move |ctx| {
        let adapter = ctx.message_adapter(Request::Decline);
        reply.tell(adapter);
        behavior.clone()
      });
      let _actor = kit.spawn(setup);
      let adapter = adapter_probe.receive_message();
      adapter.tell(index);
      let event = unhandled.receive_message();
      assert_eq!(event.with_message::<Box<dyn Any + Send>, _>(|_| ()), None);
      (name, event.with_message::<Request, _>(|request| *request == Request::Decline(index)))
    })
    .collect();

  assert!(
    carried.iter().all(|(_, carried)| *carried == Some(true)),
    "each declining behavior preserves payload delivered via message_adapter: {carried:?}"
  );
}

#[test]
fn an_unhandled_message_event_must_carry_unrelated_payload_sent_to_empty_via_unsafe_upcast() {
  #[derive(Debug, PartialEq)]
  struct Unrelated(usize);

  let kit = ActorTestKit::new("ReceivePartialSpec");
  let unhandled = kit.create_unhandled_message_probe();
  let actor = kit.spawn(Behaviors::empty::<Request>());

  actor.unsafe_upcast::<Unrelated>().tell(Unrelated(42));

  let event = unhandled.receive_message();
  assert_eq!(event.with_message::<Unrelated, _>(|msg| *msg == Unrelated(42)), Some(true));
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(2));
  let (start_tx, start_rx) = mpsc::channel();
  let (tx, rx) = mpsc::channel();
  let (box_tx, box_rx) = mpsc::channel();
  let reader = event.clone();
  let handle = thread::spawn(move || {
    start_rx.recv_timeout(timeout).unwrap();
    let unrelated = reader.with_message::<Request, _>(|_| ());
    tx.send(unrelated).unwrap();
    let contents =
      reader.with_message::<Box<dyn Any + Send>, _>(|boxed| boxed.downcast_ref::<Unrelated>() == Some(&Unrelated(42)));
    box_tx.send(contents).unwrap();
  });
  let read = event.with_message::<Unrelated, _>(|msg| {
    start_tx.send(()).unwrap();
    assert_eq!(rx.recv_timeout(timeout).unwrap(), None);
    assert_eq!(box_rx.try_recv(), Err(mpsc::TryRecvError::Empty));
    msg.0
  });
  assert_eq!(read, Some(42));
  assert_eq!(box_rx.recv_timeout(timeout).unwrap(), Some(true));
  handle.join().unwrap();
  assert_eq!(event.with_message::<Unrelated, _>(|msg| msg.0), Some(42));
}

#[test]
fn consumed_unhandled_messages_publish_empty_events_on_both_delivery_paths() {
  let kit = ActorTestKit::new("ConsumedUnhandled");
  let unhandled = kit.create_unhandled_message_probe();
  let actor = kit.spawn(Behaviors::receive_message(|request: Request| match request {
    | Request::Handle => Behaviors::same(),
    | Request::Decline(_) => Behaviors::unhandled(),
  }));
  let erased = actor.clone().unsafe_upcast::<Request>();
  actor.tell(Request::Handle);
  erased.tell(Request::Handle);
  unhandled.expect_no_message();
  actor.tell(Request::Decline(1));
  let typed_event = unhandled.receive_message();
  erased.tell(Request::Decline(2));
  let erased_event = unhandled.receive_message();
  for event in [typed_event, erased_event] {
    assert_eq!(event.with_message::<Request, _>(|_| ()), None);
    assert_eq!(event.with_message::<Box<dyn Any + Send>, _>(|_| ()), None);
  }
  unhandled.expect_no_message();
}

#[test]
fn a_registered_adapter_preserves_nested_erased_boxes_like_direct_delivery() {
  type Erased = Box<dyn Any + Send>;

  fn boxed((value, nested): (u32, bool)) -> Erased {
    let inner: Erased = Box::new(value);
    if nested {
      Box::new(inner)
    } else {
      inner
    }
  }

  let kit = ActorTestKit::new("NestedErased");
  let unhandled = kit.create_unhandled_message_probe();
  for behavior in [Behaviors::empty::<Erased>(), Behaviors::receive_message_partial(PartialReceive::Unhandled)] {
    let adapters = kit.create_test_probe::<ActorRef<(u32, bool)>>();
    let reply = adapters.actor_ref().clone();
    let actor = kit.spawn(Behaviors::setup(move |ctx| {
      reply.tell(ctx.message_adapter(boxed));
      behavior.clone()
    }));
    let adapter = adapters.receive_message();
    for (value, nested) in [(41_u32, true), (42, true), (43, false)] {
      if value == 41 {
        actor.tell(boxed((value, nested)));
      } else {
        adapter.tell((value, nested));
      }
      let event = unhandled.receive_message();
      let payload = event.with_message::<Erased, _>(|outer| {
        if nested {
          outer.downcast_ref::<Erased>().and_then(|inner| inner.downcast_ref::<u32>()).copied()
        } else {
          outer.downcast_ref::<u32>().copied()
        }
      });
      assert_eq!(payload, Some(Some(value)));
      assert_eq!(event.with_message::<u32, _>(|v| *v), (!nested).then_some(value));
    }
    unhandled.expect_no_message();
  }
}

#[test]
fn an_intercepted_decline_publishes_only_once_per_delivery() {
  let kit = ActorTestKit::new("InterceptedDecline");
  let unhandled = kit.create_unhandled_message_probe();
  let monitor = kit.create_test_probe::<u32>();
  let behavior = Behaviors::receive_message_partial(PartialReceive::Unhandled);
  let actor = kit.spawn(Behaviors::monitor(monitor.actor_ref().clone(), behavior));
  actor.tell(41);
  monitor.expect_message(41);
  assert_eq!(unhandled.receive_message().with_message::<u32, _>(|value| *value), Some(41));
  unhandled.expect_no_message();
  actor.unsafe_upcast::<u32>().tell(42);
  monitor.expect_message(42);
  assert_eq!(unhandled.receive_message().with_message::<u32, _>(|value| *value), Some(42));
  unhandled.expect_no_message();
}
