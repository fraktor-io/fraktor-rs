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

use alloc::string::{String, ToString};
use alloc::vec;
use alloc::vec::Vec;
use core::mem;

use super::{spawn_family, Generations, SelfRecorder};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_selection::{
      ActorSelection, ActorSelectionMessage, InvalidSelectionElementError, SelectChildPattern, SelectionPathElement,
    },
    supervision::{ActorError, Directive, SupervisorStrategy},
    Actor, ActorContext, Identify, Props,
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

// `MessageDispatcher.scala:92-93`, `ActorSelection.scala:208-271`.
#[test]
fn a_selection_that_remoting_delivers_does_not_wait_for_its_anchor() {
  let mut family = Family::new();
  let (parent, child) = (family.parent.clone(), family.child.clone());
  let deliver = |anchor: &ActorRef, elements, wildcard_fan_out| {
    let selection = ActorSelectionMessage::new(Message::new("ping"), elements, wildcard_fan_out);
    ActorSelection::deliver_selection(anchor, parent.clone(), &selection)
  };

  parent.tell("busy", parent.clone());
  assert_eq!(deliver(&parent, vec![name("c")], false), Ok(()));
  assert_eq!((parent.has_mailbox_messages(), child.has_mailbox_messages()), (true, true));
  assert_eq!(deliver(&child, Vec::new(), false), Ok(()));
  assert_eq!(deliver(&parent, vec![name("missing")], true), Ok(()));
  family.generations.system.run_until_idle();
  assert_eq!(*family.seen.lock(), [parent.clone(), child.clone(), child]);
  assert!(family.generations.dead.lock().is_empty());

  assert_eq!(deliver(&parent, vec![name("missing")], false), Ok(()));
  let refused = deliver(&parent, vec![name("c#x")], false);
  assert!(matches!(refused, Err(InvalidSelectionElementError::InvalidUid(_))), "{refused:?}");
  family.generations.system.run_until_idle();
  assert_eq!(*family.generations.dead.lock(), ["/user/p/missing"]);
}

// The `case _` of `ActorSelection.scala:264-267`.
#[test]
fn a_reference_without_a_cell_gets_the_selection_that_remoting_delivers() {
  let mut generations = Generations::new();
  let got = Arc::new(spin::Mutex::new(Vec::new()));
  let noted = Arc::clone(&got);
  let function = generations.system.function_ref("f", move |_, message| noted.lock().push(message.display_text()));
  let selection = ActorSelectionMessage::new(Message::with_display("ping"), vec![name("c")], true);
  let sender = function.no_sender();

  assert_eq!(ActorSelection::deliver_selection(&function, sender.clone(), &selection), Ok(()));
  let direct = ActorSelectionMessage::new(Message::with_display("ping"), Vec::new(), false);
  assert_eq!(ActorSelection::deliver_selection(&function, sender, &direct), Ok(()));
  assert_eq!(got.lock().len(), 2);
  assert!(got.lock()[0].contains("ActorSelectionMessage"), "{:?}", got.lock());
  assert_eq!(got.lock()[1], "ping");
}

/// Starts `p`, whose child is `c`, and records each failure of `p` before it is resumed.
struct Boss {
  seen: Arc<spin::Mutex<Vec<ActorRef>>>,
  failures: Arc<spin::Mutex<Vec<(bool, String)>>>,
}

impl Actor for Boss {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let failures = Arc::clone(&self.failures);
    SupervisorStrategy::one_for_one(10).with_decider(move |_, cause| {
      let text = cause.message().unwrap_or_default().to_string();
      failures.lock().push((cause.is::<InvalidSelectionElementError>(), text));
      Directive::Resume
    })
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let seen = Arc::clone(&self.seen);
    let child_seen = Arc::clone(&self.seen);
    let child = Props::new(move || SelfRecorder { seen: Arc::clone(&child_seen), child: None });
    context.actor_of(Props::new(move || SelfRecorder { seen: Arc::clone(&seen), child: Some(child.clone()) }), "p")?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Supervised {
  generations: Generations,
  seen: Arc<spin::Mutex<Vec<ActorRef>>>,
  failures: Arc<spin::Mutex<Vec<(bool, String)>>>,
  parent: ActorRef,
}

impl Supervised {
  fn new() -> Self {
    let mut generations = Generations::new();
    let seen = Arc::new(spin::Mutex::new(Vec::new()));
    let failures = Arc::new(spin::Mutex::new(Vec::new()));
    let (boss_seen, boss_failures) = (Arc::clone(&seen), Arc::clone(&failures));
    let boss = Props::new(move || Boss { seen: Arc::clone(&boss_seen), failures: Arc::clone(&boss_failures) });
    let boss = generations.system.actor_of_named(boss, "boss").expect("the supervisor starts");
    generations.system.run_until_idle();
    let parent = generations.system.resolve_actor_ref(&boss.path().with_child("p"));
    Self { generations, seen, failures, parent }
  }

  /// Hands `target` the selection of `elements` and returns the failures and
  /// the dead letters it left.
  fn select(
    &mut self,
    target: &ActorRef,
    message: Message,
    elements: Vec<SelectionPathElement>,
    wildcard_fan_out: bool,
  ) -> (Vec<(bool, String)>, Vec<String>) {
    target.tell(ActorSelectionMessage::new(message, elements, wildcard_fan_out), self.parent.clone());
    self.generations.system.run_until_idle();
    (mem::take(&mut *self.failures.lock()), mem::take(&mut *self.generations.dead.lock()))
  }

  fn assert_parent_still_receives(&mut self) {
    let parent = self.parent.clone();
    self.seen.lock().clear();
    parent.tell("still there", parent.clone());
    self.generations.system.run_until_idle();
    assert_eq!(*self.seen.lock(), [parent]);
  }
}

fn name(text: &str) -> SelectionPathElement {
  SelectionPathElement::ChildName(String::from(text))
}

fn pattern(text: &str) -> SelectionPathElement {
  SelectionPathElement::ChildPattern(SelectChildPattern::new(text))
}

const NOT_A_UID: &str = "invalid uid after # in selection element: ";
const SEPARATOR: &str = "/ is a path separator and is not legal in ActorPath names: ";

/// `Integer.valueOf` of `ActorCell.splitNameAndUid` (`ActorCell.scala:399-403`)
/// and the check of `ChildActorPath` (`ActorPath.scala:359-360`) throw out of
/// `ActorCell.receiveSelection`, which fails the actor that received it.
#[test]
fn a_malformed_element_fails_the_receiving_actor_with_a_typed_error() {
  let mut supervised = Supervised::new();
  let parent = supervised.parent.clone();
  let cases = [
    (name("c#notanint"), NOT_A_UID, "[c#notanint]"),
    (name("c#99999999999999"), NOT_A_UID, "[c#99999999999999]"),
    (name("c#"), NOT_A_UID, "[c#]"),
    (name("#"), NOT_A_UID, "[#]"),
    (name("c#1#2"), NOT_A_UID, "[c#1#2]"),
    (name("a/b"), SEPARATOR, "[a/b]"),
    (name("/"), SEPARATOR, "[/]"),
    (name("a/b#7"), SEPARATOR, "[a/b]"),
    (pattern("z*#notanint"), NOT_A_UID, "[z*#notanint]"),
    (pattern("z*/b"), SEPARATOR, "[z*/b]"),
  ];

  for (element, reason, shown) in cases {
    let text = String::from(reason) + shown;
    for message in [Message::new("ping"), Message::new(Identify::new("who"))] {
      let left = supervised.select(&parent, message, vec![element.clone()], false);
      assert_eq!(left, (vec![(true, text.clone())], Vec::new()), "{element:?}");
    }
  }

  assert!(supervised.seen.lock().is_empty());
  supervised.assert_parent_still_receives();
}

/// The path of the empty reference holds every element, so a malformed one
/// behind the first that matched nothing fails the actor too
/// (`ActorSelection.scala:215-219, 230-232`).
#[test]
fn a_malformed_element_behind_an_unresolved_one_fails_the_receiving_actor() {
  let mut supervised = Supervised::new();
  let parent = supervised.parent.clone();

  let left = supervised.select(&parent, Message::new("ping"), vec![name("missing"), name("a/b")], false);

  assert_eq!(left, (vec![(true, String::from(SEPARATOR) + "[a/b]")], Vec::new()));
}

/// After a fan-out Pekko makes no empty reference, so only the uid, which the
/// lookup itself reads, can fail (`Children.scala:230-243`).
#[test]
fn after_a_fan_out_only_a_malformed_uid_fails_the_receiving_actor() {
  let mut supervised = Supervised::new();
  let parent = supervised.parent.clone();

  let separator = supervised.select(&parent, Message::new("ping"), vec![name("a/b")], true);
  let uid = supervised.select(&parent, Message::new("ping"), vec![name("c#x")], true);

  assert_eq!(separator, (Vec::new(), Vec::new()));
  assert_eq!(uid, (vec![(true, String::from(NOT_A_UID) + "[c#x]")], Vec::new()));
}

/// `ActorPath./(Iterable)` leaves out an empty element (`ActorPath.scala:236-237`),
/// `.` and a decoded name `..` are ordinary names, and `#uid` is no part of the name.
#[test]
fn an_unusual_but_legal_element_is_a_dead_letter() {
  let mut supervised = Supervised::new();
  let parent = supervised.parent.clone();
  let cases = [("", "/user/boss/p"), (".", "/user/boss/p/."), ("..", "/user/boss/p/.."), ("x#-5", "/user/boss/p/x")];

  for (text, path) in cases {
    let left = supervised.select(&parent, Message::new("ping"), vec![name(text)], false);
    assert_eq!(left, (Vec::new(), vec![String::from(path)]), "{text:?}");
  }
}

/// `Integer.valueOf` reads any decimal digit of the BMP and a leading `+`.
#[test]
fn a_uid_is_read_as_java_reads_it() {
  let mut supervised = Supervised::new();
  let parent = supervised.parent.clone();

  for text in ["c#0", "c#+0", "c#\u{0660}"] {
    let left = supervised.select(&parent, Message::new("ping"), vec![name(text)], false);
    assert_eq!(left, (Vec::new(), Vec::new()), "{text:?}");
  }

  assert_eq!(supervised.seen.lock().len(), 3);
}

/// `/temp` hands the selection to its container, whose empty reference has
/// the same path rules (`ActorRef.scala:746-771`).
#[test]
fn a_malformed_element_below_temp_fails_the_receiving_actor() {
  let mut supervised = Supervised::new();
  let parent = supervised.parent.clone();
  let up = SelectionPathElement::Parent;
  for (text, reason) in [("a/b", SEPARATOR), ("a#x", NOT_A_UID)] {
    let elements = vec![up.clone(), up.clone(), up.clone(), name("temp"), name(text)];
    let left = supervised.select(&parent, Message::new("ping"), elements, false);
    assert_eq!(left, (vec![(true, String::from(reason) + "[" + text + "]")], Vec::new()));
  }
}
