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

//! A reply to the path of an ask's reply address, after the recipient has
//! dropped the address itself (#1648).
//!
//! Pekko's `/temp` container keeps the `PromiseActorRef` it registered until
//! the ask ends (`ActorRef.scala:740`, `ActorRefProvider.scala:610-618`), so a
//! recipient that keeps only `sender().path` can reply later through
//! `context.actorSelection(path)`. AskSpec's L138 replies inside `receive`,
//! while the sender is still held; this test drops it first.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::{dead_letter::DeadLetter, Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

/// Keeps only the path of whoever asked, and replies to it through a
/// selection when told `"reply"`.
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Default)]
struct PathKeeper {
  asker: Option<ActorPath>,
}

impl Actor for PathKeeper {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&str>().copied() {
      | Some("reply") => {
        let path = self.asker.take().expect("an ask came first");
        context.actor_selection(&path).tell("late", context.self_ref());
      },
      | _ => self.asker = Some(context.sender().path()),
    };
    Ok(())
  }
}

#[test]
fn a_reply_through_the_kept_path_reaches_the_ask_after_the_address_is_dropped() {
  let mut spec = FraktorSpec::new("TempSelectionReply");
  let mut dead_listener = TestProbe::new(spec.system_mut());
  assert!(spec.system().event_stream().subscribe(Some(dead_listener.ref_handle()), EventClass::of::<DeadLetter>()));
  let keeper = spec.system_mut().actor_of_named(Props::new(PathKeeper::default), "keeper").expect("spawn keeper");

  let future = keeper.ask_with_timeout("ask", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(5))));
  keeper.tell("reply", keeper.clone());

  let reply = future
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
    .expect("the late reply reaches the ask");
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"late"));
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(200)));
  spec.terminate();
}

#[test]
fn a_reply_through_the_kept_path_reaches_the_piped_recipient_after_the_future_is_dropped() {
  let mut spec = FraktorSpec::new("TempSelectionReplyPiped");
  let mut dead_listener = TestProbe::new(spec.system_mut());
  assert!(spec.system().event_stream().subscribe(Some(dead_listener.ref_handle()), EventClass::of::<DeadLetter>()));
  let mut recipient = TestProbe::new(spec.system_mut());
  let keeper = spec.system_mut().actor_of_named(Props::new(PathKeeper::default), "keeper").expect("spawn keeper");

  let future = keeper.ask_with_timeout("ask", Timeout::new(TestTimeFactor::from_env().dilated(Duration::from_secs(5))));
  future.pipe_to(recipient.ref_handle());
  drop(future);
  keeper.tell("reply", keeper.clone());

  recipient.expect_msg_within(Duration::from_secs(1), &"late");
  dead_listener.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(200)));
  spec.terminate();
}
