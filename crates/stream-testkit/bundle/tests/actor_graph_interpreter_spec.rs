// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../impl/fusing/ActorGraphInterpreterSpec.scala` (#1888).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  boundary::{ActorOutputBoundary, Publisher},
  error::AbruptTerminationError,
  fusing::{ActorGraphInterpreter, GraphInterpreterShell},
};
use fraktor_stream_testkit::testkit::{SubscriberEvent, TestSubscriber};

#[test]
fn subfused_shell_keeps_actor_alive_after_initial_shell_completes() {
  let mut actor = ActorGraphInterpreter::new("default", 16, GraphInterpreterShell::new(1, "initial"));
  actor.register_shell(GraphInterpreterShell::new(2, "subfused"));
  assert!(actor.complete_shell(1));
  assert!(!actor.is_stopped(), "actor must stay alive while new_shells is non-empty");
  assert!(actor.finish_shell_registration());
  assert_eq!(actor.active_shell_count(), 1);
  assert!(!actor.is_stopped());
  assert!(actor.complete_shell(2));
  assert!(actor.is_stopped());
}

#[test]
fn abrupt_post_stop_aborts_both_active_and_uninitialized_shells() {
  let mut actor = ActorGraphInterpreter::new("default", 16, GraphInterpreterShell::new(1, "active"));
  actor.register_shell(GraphInterpreterShell::new(2, "uninit"));
  let aborted = actor.post_stop();
  assert!(actor.is_stopped());
  assert!(actor.is_abrupt_stop());
  assert_eq!(aborted.len(), 2);
  for s in &aborted {
    assert!(s.is_completed());
    assert!(s.is_post_stop_invoked());
    assert!(s.aborted_with().unwrap().downcast_ref::<AbruptTerminationError>().is_some());
  }
}

#[test]
fn output_boundary_rejects_second_subscriber() {
  let boundary = ActorOutputBoundary::<i32>::new();
  let sub1 = TestSubscriber::probe();
  let sub2 = TestSubscriber::probe();
  boundary.subscribe(sub1).expect("subscribe");
  boundary.subscribe(sub2.clone()).expect("subscribe");
  assert!(matches!(sub2.expect_event(), SubscriberEvent::OnSubscribe(_)));
  assert!(matches!(sub2.expect_event(), SubscriberEvent::OnError(_)));
}
