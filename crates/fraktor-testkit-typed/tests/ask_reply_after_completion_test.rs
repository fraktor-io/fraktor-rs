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

//! A reply to an `ask` that has already completed goes to dead letters, as
//! Pekko's `PromiseActorRef` sends it once its promise is completed
//! (`actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala`,
//! `PromiseActorRef.!`), and the asking actor keeps no reply reference per
//! finished ask (#1942).

use std::{
  panic::{self, AssertUnwindSafe},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::routing::TimeoutException;
use fraktor_actor_typed::{actor_ref::ActorRef, behavior::Behaviors, context::ActorContext};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Clone)]
enum TargetCommand {
  Ping(ActorRef<String>),
  ReplyAgain,
}

#[test]
fn a_reply_after_the_ask_completed_goes_to_dead_letters() {
  let kit = ActorTestKit::new("AskReplyAfterCompletion");
  let dead_letters = kit.create_dead_letter_probe();
  let probe = kit.create_test_probe::<String>();
  let reply_probe = probe.actor_ref().clone();

  let kept: Arc<Mutex<Option<ActorRef<String>>>> = Arc::new(Mutex::new(None));
  let target = kit.spawn(Behaviors::receive_message(move |command: TargetCommand| {
    match command {
      | TargetCommand::Ping(reply_to) => {
        reply_to.tell("first".to_owned());
        *kept.lock().unwrap() = Some(reply_to);
      },
      | TargetCommand::ReplyAgain => {
        if let Some(reply_to) = kept.lock().unwrap().as_ref() {
          reply_to.tell("second".to_owned());
        }
      },
    }
    Behaviors::same()
  }));

  let asked = target.clone();
  let asker = Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    context.ask(
      &asked,
      Duration::from_secs(3),
      TargetCommand::Ping,
      |res: Result<String, TimeoutException>| match res {
        | Ok(reply) => reply,
        | Err(ex) => ex.message().to_owned(),
      },
    );
    let reply_probe = reply_probe.clone();
    let target = asked.clone();
    Behaviors::receive_message(move |reply: String| {
      reply_probe.tell(reply);
      // The ask is complete once its reply is handled; reply once more.
      target.tell(TargetCommand::ReplyAgain);
      Behaviors::same()
    })
  });
  kit.spawn(asker);

  assert_eq!(probe.receive_message(), "first");
  // The late reply is the one dead letter; before the fix the finished ask's
  // reply reference swallowed it.
  dead_letters.receive_message();
  dead_letters.expect_no_message();
  probe.expect_no_message();
}

/// The ask's timeout starts before the request is made, as Pekko's
/// `PromiseActorRef` schedules it before `createRequest` runs
/// (`actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala`): when
/// making the request panics, the timeout still completes the ask, which
/// also removes its reply reference.
#[test]
fn an_ask_whose_request_panics_still_times_out() {
  let kit = ActorTestKit::new("AskRequestPanics");
  let probe = kit.create_test_probe::<String>();
  let reply_probe = probe.actor_ref().clone();
  let target = kit.spawn(Behaviors::ignore::<TargetCommand>());

  let asker = Behaviors::setup(move |context: &mut dyn ActorContext<String>| {
    let asked = panic::catch_unwind(AssertUnwindSafe(|| {
      context.ask(
        &target,
        Duration::from_millis(10),
        |_reply_to: ActorRef<String>| -> TargetCommand { panic!("cannot make the request") },
        |res: Result<String, TimeoutException>| match res {
          | Ok(reply) => reply,
          | Err(_) => "timed out".to_owned(),
        },
      );
    }));
    assert!(asked.is_err());
    let reply_probe = reply_probe.clone();
    Behaviors::receive_message(move |message: String| {
      reply_probe.tell(message);
      Behaviors::same()
    })
  });
  kit.spawn(asker);

  assert_eq!(probe.receive_message(), "timed out");
}
