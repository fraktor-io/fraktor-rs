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

//! Unit tests for scatter-gather deliveries without a running actor system.

use alloc::{vec, vec::Vec};
use core::time::Duration;
use std::sync::Mutex;

use super::ScatterGatherRoutees;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::Status;
use crate::kernel::message::Message;
use crate::kernel::routing::{
  scatter_gather::ScatterGatherReply, scatter_gather::ScatterGatherRequest, Routee, RouterDeliveryError,
};
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

const WITHIN: Duration = Duration::from_secs(5);

type Answers = Arc<Mutex<Vec<Message>>>;

fn asker(system: &mut ActorSystem) -> (ActorRef, Answers) {
  let answers = Answers::default();
  let recorded = answers.clone();
  let asker = system.function_ref("asker", move |_: Option<&ActorRef>, message: Message| {
    recorded.lock().unwrap().push(message);
  });
  (asker, answers)
}

fn failure(answers: &Answers) -> Option<RouterDeliveryError> {
  let answers = answers.lock().unwrap();
  assert_eq!(answers.len(), 1, "the asker is answered once");
  answers[0].downcast_ref::<Status>().and_then(Status::cause)?.downcast_ref::<RouterDeliveryError>().copied()
}

#[test]
fn a_delivery_without_an_actor_system_answers_with_a_typed_failure() {
  let mut system = ActorSystem::new("ScatterGatherNoSystem", Arc::new(ChannelBoundary::new()));
  let (asker, answers) = asker(&mut system);
  let routees = ScatterGatherRoutees::new(vec![Routee::ActorRef(asker.clone())], WITHIN);

  let nobody = asker.no_sender();
  routees.deliver(Message::new("question"), asker, &nobody);

  assert_eq!(failure(&answers), Some(RouterDeliveryError::NoActorSystem));
}

#[test]
fn an_ask_through_a_terminated_system_answers_with_a_typed_failure() {
  let mut asking = ActorSystem::new("ScatterGatherAsker", Arc::new(ChannelBoundary::new()));
  let (asker, answers) = asker(&mut asking);
  let mut ended = ActorSystem::new("ScatterGatherEnded", Arc::new(ChannelBoundary::new()));
  let tables = ended.dead_letters().system_tables().expect("the system has tables");
  drop(ended.terminate());
  ended.run_until_idle();
  let request = Arc::new(ScatterGatherRequest::new(asking.dead_letters()));

  assert!(ScatterGatherReply::start(&tables, &request, WITHIN, "worker".into(), "work").is_none());
  request.pipe_to(asker);

  assert_eq!(failure(&answers), Some(RouterDeliveryError::SystemNotRunning));
}
