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

//! Regression tests of a typed parent with many typed children (#2367).
//!
//! A typed parent stops a failing typed child, as Pekko tells a typed child
//! by the class of its actor (`ActorAdapter.scala:244-265`), however many
//! children it has started, stopped and started again, and its children
//! stop with it. The parent lets go of a stopped child once it has started
//! twice as many children as it remembered after it last let go, and of
//! every child when it stops.

use std::mem;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::WeakActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::adapter::{classic::ClassicActorSystemOps, typed::TypedActorRefOps};
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors};
use fraktor_actor_typed_kernel::props::Props;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_typed::TestError;

#[derive(Clone, Copy, Debug)]
enum ChildMsg {
  Stop,
  Fail,
}

#[derive(Clone, Copy, Debug)]
enum ParentMsg {
  Spawn(usize),
  Stop,
}

/// Asks every child the test has kept to stop, then keeps only weak handles
/// to them, so that the parent is the one left holding them.
fn stop_and_let_go(shared: &Shared) -> Vec<WeakActorRef> {
  let children = mem::take(&mut *shared.children.lock().unwrap());
  children
    .into_iter()
    .map(|stopping| {
      stopping.tell(ChildMsg::Stop);
      stopping.to_classic().expect("the child runs in a kernel system").downgrade()
    })
    .collect()
}

fn released(handles: &[WeakActorRef]) -> usize {
  handles.iter().filter(|handle| handle.upgrade().is_none()).count()
}

#[derive(Default)]
struct Shared {
  children: Mutex<Vec<ActorRef<ChildMsg>>>,
  starts: AtomicUsize,
}

impl Shared {
  fn children(&self) -> Vec<ActorRef<ChildMsg>> {
    self.children.lock().unwrap().clone()
  }
}

fn child(shared: Arc<Shared>) -> Behavior<ChildMsg> {
  Behaviors::setup(move |_context| {
    shared.starts.fetch_add(1, Ordering::SeqCst);
    Behaviors::try_receive_message(|message| match message {
      | ChildMsg::Stop => Ok(Behaviors::stopped()),
      | ChildMsg::Fail => Err(ActorError::from(TestError::new("typed child fails"))),
    })
  })
}

fn parent(shared: Arc<Shared>) -> Behavior<ParentMsg> {
  Behaviors::receive(move |context, message| match message {
    | ParentMsg::Spawn(count) => {
      for _ in 0..count {
        let started = context.spawn_anonymous(child(Arc::clone(&shared)));
        shared.children.lock().unwrap().push(started);
      }
      Behaviors::same()
    },
    | ParentMsg::Stop => Behaviors::stopped(),
  })
}

fn is_terminated<T>(reference: &ActorRef<T>) -> bool {
  reference.to_classic().is_some_and(|classic| classic.is_terminated())
}

fn start() -> (FraktorSpec, Arc<Shared>, ActorRef<ParentMsg>) {
  let mut spec = FraktorSpec::new("TypedChildrenSweep");
  let shared = Arc::new(Shared::default());
  let parent = spec.system_mut().spawn_anonymous(parent(Arc::clone(&shared)), &Props::empty());
  spec.system_mut().run_until_idle();
  (spec, shared, parent)
}

#[test]
fn a_typed_parent_stops_every_failing_typed_child_after_many_were_stopped_and_started_again() {
  let (mut spec, shared, parent) = start();
  for _ in 0..3 {
    parent.tell(ParentMsg::Spawn(50));
    spec.system_mut().run_until_idle();
  }
  for stopping in shared.children().iter().take(100).step_by(2) {
    stopping.tell(ChildMsg::Stop);
  }
  spec.system_mut().run_until_idle();
  for _ in 0..2 {
    parent.tell(ParentMsg::Spawn(50));
    spec.system_mut().run_until_idle();
  }
  let children = shared.children();
  assert_eq!(children.iter().filter(|started| is_terminated(started)).count(), 50);

  for failing in children.iter().filter(|started| !is_terminated(started)) {
    failing.tell(ChildMsg::Fail);
  }
  spec.system_mut().run_until_idle();

  assert!(children.iter().all(is_terminated), "every failing typed child is stopped");
  assert_eq!(shared.starts.load(Ordering::SeqCst), 250, "no typed child is restarted");
  assert!(!is_terminated(&parent));
  spec.terminate();
}

#[test]
fn the_typed_children_stop_with_their_parent() {
  let (mut spec, shared, parent) = start();
  parent.tell(ParentMsg::Spawn(100));
  spec.system_mut().run_until_idle();
  for stopping in shared.children().iter().step_by(3) {
    stopping.tell(ChildMsg::Stop);
  }
  spec.system_mut().run_until_idle();

  parent.tell(ParentMsg::Stop);
  spec.system_mut().run_until_idle();

  assert!(is_terminated(&parent));
  assert!(shared.children().iter().all(is_terminated), "every typed child stops with its parent");
  assert_eq!(shared.starts.load(Ordering::SeqCst), 100);
  spec.terminate();
}

#[test]
fn a_typed_parent_lets_go_of_its_stopped_children_once_it_has_started_as_many_again() {
  let (mut spec, shared, parent) = start();
  parent.tell(ParentMsg::Spawn(20));
  spec.system_mut().run_until_idle();
  let stopped = stop_and_let_go(&shared);
  spec.system_mut().run_until_idle();

  parent.tell(ParentMsg::Spawn(12));
  spec.system_mut().run_until_idle();

  assert_eq!(released(&stopped), stopped.len(), "the parent holds no stopped child");
  let running = shared.children();
  assert!(running.iter().all(|started| !is_terminated(started)));
  spec.terminate();
}

#[test]
fn a_stopped_typed_parent_lets_go_of_its_children() {
  let (mut spec, shared, parent) = start();
  parent.tell(ParentMsg::Spawn(10));
  spec.system_mut().run_until_idle();
  let stopped = stop_and_let_go(&shared);
  spec.system_mut().run_until_idle();

  parent.tell(ParentMsg::Stop);
  spec.system_mut().run_until_idle();

  assert!(is_terminated(&parent));
  assert_eq!(released(&stopped), stopped.len(), "a stopped parent holds no child");
  spec.terminate();
}
