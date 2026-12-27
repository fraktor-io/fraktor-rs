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

//! What `ActorContext::children` lists, checked against Pekko v2.0.0's
//! `ActorContext.children`: the child table is a `TreeMap` keyed by name
//! (`dungeon/ChildrenContainer.scala:120`), a child asked to stop stays in it
//! until its parent has handled its end (`:166-201`, `dungeon/DeathWatch.scala:115`),
//! a refused creation leaves no entry, and function references are kept apart
//! (`dungeon/Children.scala:66-70`).

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  actor::{Actor, ActorContext, Props, Terminated},
  message::Message,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const UNKNOWN_DISPATCHER: &str = "missing-dispatcher";

#[derive(Clone)]
struct Spawn(&'static str);

#[derive(Clone)]
struct SpawnRefused(&'static str);

#[derive(Clone)]
struct AddFunctionRef;

#[derive(Clone)]
struct StopChild(&'static str);

#[derive(Clone)]
struct List;

#[derive(Clone, Debug, PartialEq)]
struct Report {
  names: Vec<String>,
  every_listed_child_is_found_by_name: bool,
  stopping_child_is_found_by_name: Option<bool>,
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Parent {
  probe: ActorRef,
}

impl Parent {
  fn report(&self, context: &ActorContext<'_>, stopping: Option<&str>) {
    let children = context.children();
    let names = children.iter().map(|child| child.path().name().to_string()).collect();
    let every_listed_child_is_found_by_name =
      children.iter().all(|child| context.child(child.path().name()).as_ref() == Some(child));
    let stopping_child_is_found_by_name = stopping.map(|name| context.child(name).is_some());
    let report = Report { names, every_listed_child_is_found_by_name, stopping_child_is_found_by_name };
    self.probe.tell(report, context.self_ref());
  }
}

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Spawn(name)) = message.downcast_ref::<Spawn>() {
      let _ = context.actor_of(Props::new(|| Idle), name).expect("the parent starts its child");
      self.report(context, None);
    } else if let Some(SpawnRefused(name)) = message.downcast_ref::<SpawnRefused>() {
      let _ = context
        .actor_of(Props::new(|| Idle).with_dispatcher(UNKNOWN_DISPATCHER), name)
        .expect_err("an undefined dispatcher refuses the child");
      self.report(context, None);
    } else if message.downcast_ref::<AddFunctionRef>().is_some() {
      let _ = context.add_function_ref(|_, _| {});
      self.report(context, None);
    } else if let Some(StopChild(name)) = message.downcast_ref::<StopChild>() {
      let child = context.child(name).expect("the child to stop is live");
      let _ = context.watch(&child)?;
      context.stop(&child);
      self.report(context, Some(name));
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let name = terminated.target().path().name().to_string();
      self.report(context, Some(&name));
    } else if message.downcast_ref::<List>().is_some() {
      self.report(context, None);
    };
    Ok(())
  }
}

fn report(names: &[&str], stopping_child_is_found_by_name: Option<bool>) -> Report {
  Report {
    names: names.iter().map(|name| (*name).to_string()).collect(),
    every_listed_child_is_found_by_name: true,
    stopping_child_is_found_by_name,
  }
}

fn start_parent(spec: &mut FraktorSpec, probe: &TestProbe) -> ActorRef {
  let probe_ref = probe.ref_handle();
  spec
    .system_mut()
    .actor_of_named(Props::new(move || Parent { probe: probe_ref.clone() }), "parent")
    .expect("the parent starts")
}

#[test]
fn children_are_listed_by_name_not_by_creation() {
  let mut spec = FraktorSpec::new("ActorContextChildrenOrder");
  let mut probe = TestProbe::with_name(spec.system_mut(), "probe");
  let parent = start_parent(&mut spec, &probe);

  for name in ["b", "c", "a"] {
    parent.tell(Spawn(name), probe.ref_handle());
  }
  assert_eq!(probe.expect_msg_type::<Report>(), report(&["b"], None));
  assert_eq!(probe.expect_msg_type::<Report>(), report(&["b", "c"], None));
  assert_eq!(probe.expect_msg_type::<Report>(), report(&["a", "b", "c"], None));

  spec.terminate();
}

#[test]
fn a_stopping_child_stays_listed_until_its_parent_handles_its_end() {
  let mut spec = FraktorSpec::new("ActorContextChildrenStopping");
  let mut probe = TestProbe::with_name(spec.system_mut(), "probe");
  let parent = start_parent(&mut spec, &probe);

  parent.tell(Spawn("a"), probe.ref_handle());
  parent.tell(Spawn("b"), probe.ref_handle());
  parent.tell(StopChild("a"), probe.ref_handle());
  assert_eq!(probe.expect_msg_type::<Report>(), report(&["a"], None));
  assert_eq!(probe.expect_msg_type::<Report>(), report(&["a", "b"], None));
  assert_eq!(probe.expect_msg_type::<Report>(), report(&["a", "b"], Some(true)), "asked to stop, not yet ended");
  assert_eq!(probe.expect_msg_type::<Report>(), report(&["b"], Some(false)), "the parent has handled the end");

  spec.terminate();
}

#[test]
fn refused_children_and_function_references_are_not_listed() {
  let mut spec = FraktorSpec::new("ActorContextChildrenRefused");
  let mut probe = TestProbe::with_name(spec.system_mut(), "probe");
  let parent = start_parent(&mut spec, &probe);

  parent.tell(Spawn("a"), probe.ref_handle());
  parent.tell(SpawnRefused("b"), probe.ref_handle());
  parent.tell(AddFunctionRef, probe.ref_handle());
  parent.tell(List, probe.ref_handle());
  assert_eq!(probe.expect_msg_type::<Report>(), report(&["a"], None));
  assert_eq!(probe.expect_msg_type::<Report>(), report(&["a"], None), "a refused creation leaves no entry");
  assert_eq!(probe.expect_msg_type::<Report>(), report(&["a"], None), "a function reference is not a child");
  assert_eq!(probe.expect_msg_type::<Report>(), report(&["a"], None));

  spec.terminate();
}
