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

//! Owned payload delivery through actor reference sources with and without backpressure.

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share helpers and each uses only a part of them")]
mod support {
  mod actor_probe;
  mod test_system;
  mod test_time;

  pub(super) use actor_probe::ActorProbe;
  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  any::Any,
  sync::mpsc::{self, Sender},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::actor_system::ActorSystem, message::Message};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefBackpressureSource, ActorRefSource, CompletionMatcher, FailureMatcher},
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::OverflowStrategy,
  shape::InletId,
  stage::{InHandler, StageContext, StageLogic},
};
use support::{ActorProbe, TestSystem};

const EVENT_LIMIT: usize = 10_000;
const IN: InletId = InletId::new(0);

struct TextElement(String);

struct UntypedDownstream(Sender<Box<dyn Any + Send>>);

impl InHandler for UntypedDownstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.send(cx.grab_any(IN).expect("a pushed value")).expect("downstream receiver");
    Ok(())
  }
}

fn drive(system: &mut ActorSystem, interpreter: &mut GraphInterpreter) {
  loop {
    system.run_until_idle();
    let inputs = interpreter.run_async_inputs(usize::MAX, EVENT_LIMIT);
    let events = interpreter.execute(EVENT_LIMIT);
    if inputs == 0 && events == 0 {
      return;
    }
  }
}

fn assert_owned_value_reaches_untyped_downstream<T: Any + Send + Sync>(
  backpressure: bool,
  demand_first: bool,
  release_share: bool,
  text: T,
  read_owned: impl FnOnce(T) -> String,
) {
  let (mut system, supervisor) = TestSystem::start("ActorRefSourceOwnedPayload");
  let mut sender = ActorProbe::new(&mut system);
  let (source, reference) = if backpressure {
    ActorRefBackpressureSource::<i32>::new(
      None,
      Message::new("ack"),
      CompletionMatcher::empty(),
      FailureMatcher::empty(),
    )
    .create_logic(0, &Attributes::none(), &supervisor)
    .expect("stage actor")
  } else {
    ActorRefSource::<i32>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 2, OverflowStrategy::Fail)
      .try_create_logic(0, &Attributes::none(), &supervisor)
      .expect("register source")
  };
  let (values, received) = mpsc::channel();
  let mut downstream = StageLogic::new(vec![0], vec![]);
  downstream.set_in_handler(0, Box::new(UntypedDownstream(values)));
  let mut interpreter =
    GraphInterpreter::new(vec![source, downstream], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
      .with_supervisor(supervisor);
  interpreter.init();
  if demand_first {
    interpreter.with_stage_context(1, |cx| cx.pull(IN).expect("downstream demand"));
  }
  drive(&mut system, &mut interpreter);

  let element = Message::new(text);
  let retained = release_share.then(|| element.clone());
  reference.tell(element, sender.reference());
  if let Some(retained) = retained {
    // Run the source's input before releasing the share. Leave the downstream
    // push queued when demand was already present, so grab_any runs afterwards.
    system.run_until_idle();
    assert_eq!(interpreter.run_async_inputs(1, 0), 1);
    assert!(matches!(received.try_recv(), Err(mpsc::TryRecvError::Empty)));
    assert_eq!(interpreter.connection(0).has_any_payload(), demand_first);
    drop(retained);
  }
  drive(&mut system, &mut interpreter);
  if !demand_first {
    assert!(matches!(received.try_recv(), Err(mpsc::TryRecvError::Empty)));
    assert!(sender.receive(Duration::ZERO).is_none(), "no ack without demand");
    interpreter.with_stage_context(1, |cx| cx.pull(IN).expect("downstream demand"));
    drive(&mut system, &mut interpreter);
  }

  let value = received.try_recv().expect("the singly owned out-of-type value was not delivered");
  let owned = *value.downcast::<T>().expect("grab_any did not return the original owned type");
  assert_eq!(read_owned(owned), "not an integer");
  assert!(matches!(received.try_recv(), Err(mpsc::TryRecvError::Empty)), "one value per request");
  if backpressure {
    sender.expect_msg("ack");
  }
  assert!(sender.receive(Duration::ZERO).is_none(), "no extra ack");
}

#[test]
fn actor_ref_source_delivers_owned_out_of_type_value() {
  for demand_first in [true, false] {
    assert_owned_value_reaches_untyped_downstream(
      false,
      demand_first,
      false,
      TextElement(String::from("not an integer")),
      |TextElement(text)| text,
    );
  }
}

#[test]
fn actor_ref_backpressure_source_delivers_owned_out_of_type_value() {
  for demand_first in [true, false] {
    assert_owned_value_reaches_untyped_downstream(
      true,
      demand_first,
      false,
      TextElement(String::from("not an integer")),
      |TextElement(text)| text,
    );
  }
}

#[test]
fn both_sources_deliver_an_owned_value_after_the_sender_releases_its_share() {
  for backpressure in [false, true] {
    for demand_first in [false, true] {
      assert_owned_value_reaches_untyped_downstream(
        backpressure,
        demand_first,
        true,
        TextElement(String::from("not an integer")),
        |TextElement(text)| text,
      );
    }
  }
}

#[test]
fn both_sources_deliver_owned_strings_before_and_after_sharing() {
  for backpressure in [false, true] {
    for demand_first in [false, true] {
      for release_share in [false, true] {
        assert_owned_value_reaches_untyped_downstream(
          backpressure,
          demand_first,
          release_share,
          String::from("not an integer"),
          |text| text,
        );
      }
    }
  }
}
