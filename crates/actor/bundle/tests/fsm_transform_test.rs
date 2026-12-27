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

// The two sides of `TransformHelper.using` (`FSM.scala:530-533`, #1659)
// beside the `FSMActorSpec` case: `func.andThen(andThen.orElse { case x =>
// x })` leaves an event the wrapped function does not handle unhandled,
// without calling `andThen`, and a case `andThen` does not change keeps
// the wrapped function's answer.

use core::time::Duration;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::{
  fsm::{Fsm, FsmState, FsmView},
  ActorContext, Props,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;

fn word(event: &Message) -> Option<&'static str> {
  event.downcast_ref::<&'static str>().copied()
}

#[test]
fn an_event_the_wrapped_function_does_not_handle_is_not_transformed() {
  let mut spec = FraktorSpec::new("FsmTransform");
  let calls = Arc::new(AtomicUsize::new(0));
  let and_then_calls = Arc::clone(&calls);
  let fsm = spec.system_mut().actor_of(Props::with_context(move |context| {
    let and_then_calls = Arc::clone(&and_then_calls);
    let mut fsm: Fsm<i32, i32> = Fsm::new(context);
    fsm.start_with(0, 0);
    fsm.when(
      0,
      Fsm::transform(|_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, _: &i32| {
        let Some(received) = word(event) else {
          return Ok(None);
        };
        match received {
          | "go" => Ok(Some(FsmState::stay())),
          | _ => Ok(None),
        }
      })
      .using(move |state| {
        and_then_calls.fetch_add(1, Ordering::SeqCst);
        state
      }),
    );
    // The next function of the state answers what the composed one leaves.
    fsm.when(0, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _: &i32| {
      Ok(Some(FsmState::stay().replying("fell through")))
    });
    fsm
  }));
  fsm.tell("other", spec.test_actor());
  spec.expect_msg_within(Duration::from_secs(3), &"fell through");
  assert_eq!(calls.load(Ordering::SeqCst), 0, "andThen is not called for an unhandled event");
  spec.terminate();
}

#[test]
fn a_case_and_then_does_not_change_keeps_the_answer() {
  let mut spec = FraktorSpec::new("FsmTransform");
  let fsm = spec.system_mut().actor_of(Props::with_context(|context| {
    let mut fsm: Fsm<i32, i32> = Fsm::new(context);
    fsm.start_with(0, 0);
    fsm.when(
      0,
      Fsm::transform(|_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, _: &i32| {
        let Some(received) = word(event) else {
          return Ok(None);
        };
        match received {
          | "keep" => Ok(Some(FsmState::stay().replying("kept"))),
          | _ => Ok(None),
        }
      })
      .using(|state| state),
    );
    fsm
  }));
  fsm.tell("keep", spec.test_actor());
  spec.expect_msg_within(Duration::from_secs(3), &"kept");
  spec.terminate();
}
