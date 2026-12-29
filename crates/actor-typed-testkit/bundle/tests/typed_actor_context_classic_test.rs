// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Real-system tests of the two entry points the typed context gives the
//! public adapter (#1882): `ActorContext::classic_actor_of`, behind
//! `TypedActorContextOps::actor_of` and `actor_of_named`, and
//! `ActorContext::lend_classic`, behind `TypedActorContextOps::to_classic`.
//! The stubbed context of the test kit has no kernel actor, so both answer
//! `None` there.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext as ClassicActorContext, Props as ClassicProps};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::adapter::{classic::ClassicActorRefOps, typed::TypedActorContextOps};
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use fraktor_testkit_typed::behavior_test_kit::BehaviorTestKit;

/// A classic actor that handles nothing.
struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn idle() -> ClassicProps {
  ClassicProps::new(|| Idle)
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Report {
  Started(String),
  Refused,
  Lent(String),
  AnonymousChildOf(String),
}

/// Starts a named and an anonymous classic child, asks for the name again,
/// and reports what the classic context it is lent names.
fn starter(reports: ActorRef<Report>) -> Behavior<&'static str> {
  Behaviors::receive(move |context: &mut dyn ActorContext<&'static str>, message: &'static str| {
    match message {
      | "start" => {
        let named = context.classic_actor_of(idle(), Some("echo")).expect("a kernel actor runs the behavior");
        let named = named.expect("the name is free");
        reports.tell(Report::Started(named.path().name().to_owned()));
        let again = context.classic_actor_of(idle(), Some("echo")).expect("a kernel actor runs the behavior");
        if again.is_err() {
          reports.tell(Report::Refused);
        }
        let anonymous = context.actor_of(idle()).expect("a kernel actor runs the behavior");
        let parent = context.to_classic(|classic| classic.self_ref()).expect("a kernel actor runs the behavior");
        let is_child = anonymous.path().parent() == parent.path();
        reports.tell(Report::AnonymousChildOf(if is_child { parent.path().to_string() } else { String::new() }));
      },
      | "lend" => {
        let mut lent: Option<ClassicActorRef> = None;
        let was_lent = context.lend_classic(&mut |classic| lent = Some(classic.self_ref()));
        if was_lent {
          let lent = lent.expect("the context was lent");
          reports.tell(Report::Lent(lent.path().to_string()));
        }
      },
      | other => panic!("unexpected message {other}"),
    }
    Behaviors::same()
  })
}

#[test]
fn classic_actor_of_starts_named_and_anonymous_classic_children() {
  let mut kit = ActorTestKit::new("TypedActorContextClassicActorOf");
  let probe = kit.create_test_probe::<Report>();
  let actor = kit.spawn(starter(probe.actor_ref().clone()));
  actor.tell("start");
  assert_eq!(probe.receive_message(), Report::Started(String::from("echo")));
  assert_eq!(probe.receive_message(), Report::Refused);
  assert_eq!(probe.receive_message(), Report::AnonymousChildOf(actor.path().to_string()));
  kit.shutdown_test_kit();
}

#[test]
fn lend_classic_lends_the_kernel_context_of_the_actor() {
  let mut kit = ActorTestKit::new("TypedActorContextLendClassic");
  let probe = kit.create_test_probe::<Report>();
  let actor = kit.spawn(starter(probe.actor_ref().clone()));
  actor.tell("lend");
  assert_eq!(probe.receive_message(), Report::Lent(actor.path().to_string()));
  kit.shutdown_test_kit();
}

#[test]
fn a_context_without_a_kernel_actor_lends_nothing() {
  let seen: Arc<Mutex<Vec<bool>>> = Arc::new(Mutex::new(Vec::new()));
  let record = Arc::clone(&seen);
  let mut kit = BehaviorTestKit::new(Behaviors::receive(move |context: &mut dyn ActorContext<()>, ()| {
    record.lock().unwrap().push(context.actor_of(idle()).is_none());
    record.lock().unwrap().push(context.to_classic(|classic| classic.self_ref()).is_none());
    record.lock().unwrap().push(context.self_ref().classic_ref().map(|classic| classic.to_typed::<()>()).is_none());
    Behaviors::same()
  }));
  kit.run(());
  assert_eq!(*seen.lock().unwrap(), vec![true, true, true]);
}
