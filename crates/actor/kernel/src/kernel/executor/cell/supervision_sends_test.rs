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

use super::SupervisionSends;
use crate::kernel::{
  actor::actor_path::{ActorPath, RootActorPath},
  actor::actor_ref::{next_actor_ref, ActorRef},
  dispatch::{RestartCause, SystemMessage},
  execution_host::DropBoth,
  executor::FunctionBoundary,
};
use fraktor_actor_domain::actor::Address;

use core::slice;
fn child(name: &str) -> ActorRef {
  let parent = ActorPath::from_root(RootActorPath::new(Address::new("fraktor", "supervision"))).with_child("parent");
  next_actor_ref(parent.with_child(name), Arc::new(FunctionBoundary::ignoring()))
}

fn cause(text: &str) -> RestartCause {
  RestartCause {
    cause_name: "Supervision",
    cause_type: "&str",
    message: Some(String::from(text)),
    causes: DropBoth::new(None, None),
    actor_path: None,
  }
}

/// Names each send `(child, kind, cause message)`.
fn named(
  children: &[(&'static str, &ActorRef)],
  sends: SupervisionSends,
) -> Vec<(&'static str, &'static str, Option<String>)> {
  sends
    .into_sends()
    .into_iter()
    .map(|(target, message)| {
      let name = children.iter().find(|(_, child)| **child == target).map(|(name, _)| *name).expect("a known child");
      match message {
        | SystemMessage::Suspend => (name, "Suspend", None),
        | SystemMessage::Resume { cause } => {
          (name, "Resume", cause.map(|cause| cause.message().unwrap_or_default().to_string()))
        },
        | other => panic!("a supervision decision sent {other:?}"),
      }
    })
    .collect()
}

#[test]
fn suspend_spares_the_given_children_and_keeps_the_order() {
  let (a, b, c) = (child("a"), child("b"), child("c"));
  let sends = SupervisionSends::suspend(vec![c.clone(), b.clone(), a.clone()], slice::from_ref(&b));
  assert_eq!(named(&[("a", &a), ("b", &b), ("c", &c)], sends), [("c", "Suspend", None), ("a", "Suspend", None)]);
}

#[test]
fn resume_gives_the_cause_to_the_perpetrator_only() {
  let (x, y) = (child("x"), child("y"));
  let sends = SupervisionSends::resume(vec![x.clone(), y.clone()], Some(&y), Some(&cause("boom")));
  assert_eq!(
    named(&[("x", &x), ("y", &y)], sends),
    [("x", "Resume", None), ("y", "Resume", Some(String::from("boom")))]
  );
}

#[test]
fn resume_without_a_cause_leaves_every_child_causeless() {
  let (x, y) = (child("x"), child("y"));
  let sends = SupervisionSends::resume(vec![x.clone(), y.clone()], Some(&x), None);
  assert_eq!(named(&[("x", &x), ("y", &y)], sends), [("x", "Resume", None), ("y", "Resume", None)]);
}

#[test]
fn resume_failed_resumes_the_child_with_its_cause() {
  let x = child("x");
  let sends = SupervisionSends::resume_failed(&x, cause("boom"));
  assert_eq!(named(&[("x", &x)], sends), [("x", "Resume", Some(String::from("boom")))]);
}
