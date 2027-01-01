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

use alloc::string::String;
use alloc::vec::Vec;
use std::sync::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::logging::Error;
use crate::kernel::dispatch::DispatchFailureReporting;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

/// The subscriber of the dead letters reports a failure at the first one, and the reader of that report tells
/// them the second one. It waits until the report is over, and its subscribers still run inside that report.
#[test]
fn a_letter_that_a_report_has_raised_is_delivered_inside_that_report() {
  let mut system = ActorSystem::new("PublicationTest", Arc::new(ChannelBoundary::new()));
  let stream = system.event_stream();
  let reader = {
    let weak = system.downgrade();
    system.function_ref("reader", move |_: Option<&ActorRef>, _: Message| {
      let dead_letters = weak.dead_letters();
      dead_letters.tell("raised by the report", dead_letters.no_sender());
    })
  };
  assert!(stream.subscribe(Some(reader), EventClass::of::<Error>()), "it is a new subscription");
  let heard: Arc<Mutex<Vec<(&'static str, bool)>>> = Arc::default();
  let letters = {
    let (weak, heard) = (system.downgrade(), Arc::clone(&heard));
    system.function_ref("letters", move |_: Option<&ActorRef>, message: Message| {
      let letter = message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref::<&str>());
      let Some(text) = letter.copied() else {
        return;
      };
      let in_report = DispatchFailureReporting::is_reporting(|| weak.caller_context_id());
      heard.lock().unwrap().push((text, in_report));
      if text == "first" {
        let stream = weak.event_stream().expect("the system runs");
        DispatchFailureReporting::report(&stream, Error::new(String::from("test"), 0, "a failure"));
        assert_eq!(heard.lock().unwrap().len(), 1, "the letter of the reader waits");
      }
    })
  };
  assert!(stream.subscribe(Some(letters), EventClass::of::<DeadLetter>()), "it is a new subscription");

  let dead_letters = system.dead_letters();
  dead_letters.tell("first", dead_letters.no_sender());
  dead_letters.tell("last", dead_letters.no_sender());

  assert_eq!(*heard.lock().unwrap(), [("first", false), ("raised by the report", true), ("last", false)]);
}
