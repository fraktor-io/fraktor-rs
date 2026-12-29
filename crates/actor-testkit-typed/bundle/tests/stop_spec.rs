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

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StopSpec.scala`.

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  behavior::{BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal},
  context::ActorContext,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const SYSTEM_NAME: &str = "StopSpec";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Done;

struct PassThroughInterceptor;

impl BehaviorInterceptor<(), ()> for PassThroughInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<()>,
    message: (),
    target: &ReceiveTarget<'_, ()>,
  ) -> Result<PartialReceive<()>, ActorError> {
    target.apply(ctx, message)
  }
}

// StopSpec.scala L33-41: "execute the post stop when stopping after setup"
#[test]
fn executes_post_stop_when_stopping_after_setup() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<Done>();
  let probe_ref = probe.actor_ref().clone();

  let _actor = kit.spawn(Behaviors::setup::<(), _>(move |_| {
    let done = probe_ref.clone();
    Behaviors::stopped_with_post_stop(move || {
      done.tell(Done);
    })
  }));

  probe.expect_message(Done);
}

// StopSpec.scala L43-53: "execute the post stop"
#[test]
fn executes_post_stop() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<Done>();
  let probe_ref = probe.actor_ref().clone();

  let actor = kit.spawn(Behaviors::receive_message_partial::<String, _>(move |msg| {
    if msg == "stop" {
      let done = probe_ref.clone();
      PartialReceive::Handled(Behaviors::stopped_with_post_stop(move || {
        done.tell(Done);
      }))
    } else {
      PartialReceive::Unhandled(msg)
    }
  }));

  actor.tell(String::from("stop"));
  probe.expect_message(Done);
}

// StopSpec.scala L55-73: "signal PostStop and then execute the post stop"
#[test]
fn signals_post_stop_and_then_executes_post_stop() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<String>();
  let callback_probe = probe.actor_ref().clone();
  let signal_probe = probe.actor_ref().clone();

  let actor = kit.spawn(Behaviors::receive_with_signal::<String, _, _>(
    move |_, msg| match msg.as_str() {
      | "stop" => {
        let cb_probe = callback_probe.clone();
        Behaviors::stopped_with_post_stop(move || {
          cb_probe.tell(String::from("callback"));
        })
      },
      | _ => Behaviors::unhandled(),
    },
    move |_, signal| match signal {
      | Signal::PostStop => {
        signal_probe.tell(String::from("signal"));
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    },
  ));

  actor.tell(String::from("stop"));
  probe.expect_message(String::from("signal"));
  probe.expect_message(String::from("callback"));
}

// StopSpec.scala L76-92: "execute the post stop when wrapped"
#[test]
fn executes_post_stop_when_wrapped() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<Done>();
  let probe_ref = probe.actor_ref().clone();

  let _actor = kit.spawn(Behaviors::setup::<(), _>(move |_| {
    let done = probe_ref.clone();
    Behaviors::intercept(
      || PassThroughInterceptor,
      Behaviors::stopped_with_post_stop(move || {
        done.tell(Done);
      }),
    )
  }));

  probe.expect_message(Done);
}

// StopSpec.scala L95-102: "execute the post stop early"
#[test]
fn executes_post_stop_early() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<Done>();
  let probe_ref = probe.actor_ref().clone();

  let _actor = kit.spawn(Behaviors::stopped_with_post_stop::<(), _>(move || {
    probe_ref.tell(Done);
  }));

  probe.expect_message(Done);
}
