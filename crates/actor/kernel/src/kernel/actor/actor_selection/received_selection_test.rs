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

//! A selection that an actor receives as a message goes on from that actor
//! (`ActorCell.receiveSelection`, `ActorCell.scala:603-607`).

use alloc::vec::Vec;

use super::{spawn_family, Generations};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_selection::{ActorSelectionMessage, SelectionPathElement},
    Identify,
  },
  message::Message,
  sync::Arc,
};

struct Family {
  generations: Generations,
  seen: Arc<spin::Mutex<Vec<ActorRef>>>,
  parent: ActorRef,
  child: ActorRef,
}

impl Family {
  fn new() -> Self {
    let mut generations = Generations::new();
    let seen = Arc::new(spin::Mutex::new(Vec::new()));
    let (parent, child) = spawn_family(&mut generations, &seen);
    Self { generations, seen, parent, child }
  }

  /// Tells `target` the selection of `path` as another system would.
  fn receive(&mut self, target: &ActorRef, message: Message, path: &[&str], wildcard_fan_out: bool, sender: &ActorRef) {
    let elements = path.iter().map(|text| SelectionPathElement::parse(*text)).collect();
    target.tell(ActorSelectionMessage::new(message, elements, wildcard_fan_out), sender.clone());
    self.generations.system.run_until_idle();
  }

  fn ping(&mut self, target: &ActorRef, path: &[&str], wildcard_fan_out: bool) {
    let sender = self.parent.clone();
    self.receive(target, Message::new("ping"), path, wildcard_fan_out, &sender);
  }
}

#[test]
fn an_empty_selection_hands_its_message_to_the_actor_itself() {
  let mut family = Family::new();
  let parent = family.parent.clone();

  family.ping(&parent, &[], false);

  assert_eq!(*family.seen.lock(), [parent]);
}

#[test]
fn a_received_selection_goes_on_to_the_child_the_pattern_and_the_parent() {
  let mut family = Family::new();
  let (parent, child) = (family.parent.clone(), family.child.clone());

  family.ping(&parent, &["c"], false);
  family.ping(&parent, &["*"], false);
  family.ping(&child, &[".."], false);

  assert_eq!(*family.seen.lock(), [child.clone(), child, parent]);
}

#[test]
fn a_received_selection_of_nobody_is_a_dead_letter_unless_a_pattern_fanned_out_before() {
  let mut family = Family::new();
  let parent = family.parent.clone();

  family.ping(&parent, &["missing"], true);
  assert!(family.generations.dead.lock().is_empty());
  family.ping(&parent, &["missing"], false);

  assert!(family.seen.lock().is_empty());
  assert_eq!(*family.generations.dead.lock(), ["/user/p/missing"]);
}

#[test]
fn a_selection_for_a_stopped_actor_is_a_dead_letter_with_its_own_message() {
  let mut family = Family::new();
  let child = family.child.clone();
  family.generations.system.stop(&child);
  family.generations.system.run_until_idle();

  family.ping(&child, &["x"], false);

  assert_eq!(*family.generations.dead.lock(), ["/deadLetters"]);
}

#[test]
fn an_identify_in_a_received_selection_is_answered_by_the_selected_child() {
  let mut family = Family::new();
  let (parent, child) = (family.parent.clone(), family.child.clone());
  let props = family.generations.recorder_props();
  let asker = family.generations.system.actor_of_named(props, "asker").expect("the asker starts");

  family.receive(&parent, Message::new(Identify::new("who")), &["c"], false, &asker);

  assert_eq!(*family.generations.received.lock(), [child]);
  assert!(family.seen.lock().is_empty());
}
