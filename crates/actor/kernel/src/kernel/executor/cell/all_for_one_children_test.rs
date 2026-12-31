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

use alloc::{
  string::{String, ToString},
  sync::Arc,
  vec,
  vec::Vec,
};

use super::AllForOneChildren;
use crate::kernel::{
  actor::actor_path::{ActorPath, RootActorPath},
  actor::actor_ref::{next_actor_ref, ActorRef},
  dispatch::{RestartCause, SystemMessage},
  execution_host::DropBoth,
  executor::FunctionBoundary,
};
use fraktor_actor_domain::actor::Address;

fn child(name: &str) -> ActorRef {
  let parent = ActorPath::from_root(RootActorPath::new(Address::new("fraktor", "all-for-one"))).with_child("parent");
  next_actor_ref(parent.with_child(name), Arc::new(FunctionBoundary::ignoring()))
}

fn cause(text: &str) -> RestartCause {
  RestartCause {
    cause_name: "AllForOne",
    cause_type: "&str",
    message: Some(String::from(text)),
    causes: DropBoth::new(None, None),
    actor_path: None,
  }
}

/// The children as the table holds them: `b` was spawned before `a`.
fn table() -> (ActorRef, ActorRef, AllForOneChildren) {
  let (a, b) = (child("a"), child("b"));
  let children = AllForOneChildren::by_name(vec![(String::from("b"), b.clone()), (String::from("a"), a.clone())]);
  (a, b, children)
}

fn named(a: &ActorRef, sends: &[(ActorRef, SystemMessage)]) -> Vec<(&'static str, &'static str)> {
  sends
    .iter()
    .map(|(target, message)| {
      let name = if target == a { "a" } else { "b" };
      let kind = match message {
        | SystemMessage::Suspend => "Suspend",
        | SystemMessage::Recreate { .. } => "Recreate",
        | other => panic!("an all-for-one restart sent {other:?}"),
      };
      (name, kind)
    })
    .collect()
}

#[test]
fn children_stand_in_name_order_not_in_spawn_order() {
  let (a, b, children) = table();
  assert_eq!(children.iter().cloned().collect::<Vec<_>>(), [a, b]);
}

#[test]
fn a_restart_for_a_failure_of_a_suspends_only_b_child_by_child_in_name_order() {
  let (a, _, children) = table();
  let sends = children.restart_sends(&a, &cause("boom")).into_sends();
  assert_eq!(named(&a, &sends), [("a", "Recreate"), ("b", "Suspend"), ("b", "Recreate")]);
}

#[test]
fn a_restart_for_a_failure_of_b_suspends_only_a_child_by_child_in_name_order() {
  let (a, b, children) = table();
  let sends = children.restart_sends(&b, &cause("boom")).into_sends();
  assert_eq!(named(&a, &sends), [("a", "Suspend"), ("a", "Recreate"), ("b", "Recreate")]);
}

#[test]
fn every_recreate_carries_the_failure_cause() {
  let (a, _, children) = table();
  let messages: Vec<String> = children
    .restart_sends(&a, &cause("boom"))
    .into_sends()
    .into_iter()
    .filter_map(|(_, message)| match message {
      | SystemMessage::Recreate { cause } => Some(cause.message().unwrap_or_default().to_string()),
      | _ => None,
    })
    .collect();
  assert_eq!(messages, ["boom", "boom"]);
}
