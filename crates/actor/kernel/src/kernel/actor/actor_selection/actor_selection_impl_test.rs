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

//! Unit tests for [`ActorSelection`](super::ActorSelection): equality and
//! hashing, the original's `toString`, `toSerializationFormat`, `forward`,
//! and construction from any anchor, after `ActorSelectionSpec` (Pekko v2.0.0).

use alloc::format;
use alloc::string::String;
use alloc::string::ToString;
use alloc::vec;
use alloc::vec::Vec;
use core::hash::Hash;
use core::hash::Hasher;

use std::collections::hash_map::DefaultHasher;
use std::panic::{catch_unwind, AssertUnwindSafe};

use super::ActorSelection;
use super::ActorSelectionMessage;
use super::SelectionPathElement;
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::ActorIdentity;
use crate::kernel::actor::Identify;
use crate::kernel::actor::PoisonPill;
use crate::kernel::actor::Props;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::routing::router_config::PoolKind;
use crate::kernel::routing::router_config::RouterConfig;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

// The traces ask, which only the blocking waits' build offers.
mod anchor_mbt_test;
#[cfg(feature = "blocking-api")]
mod cellless_anchor_mbt_test;
mod empty_ref_routing_mbt_test;
mod forward_and_elements_mbt_test;
#[cfg(feature = "test-support")]
mod incarnation_mbt_test;
mod received_selection_test;
mod temp_container_mbt_test;

use crate::kernel::actor::actor_ref::SystemRoute;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::executor::Executor;
use crate::kernel::executor::FunctionBoundary;
#[cfg(feature = "blocking-api")]
use core::time::Duration;
struct NoOp;

impl Actor for NoOp {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Parent;

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.actor_of(Props::new(|| NoOp), "c21").expect("c21 starts");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Relay {
  selection: ActorSelection,
}

impl Actor for Relay {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.selection.forward(message, context);
    Ok(())
  }
}

struct Recorder {
  senders: Arc<spin::Mutex<Vec<ActorRef>>>,
}

impl Actor for Recorder {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.senders.lock().push(context.sender());
    Ok(())
  }
}

struct Fixture {
  system: ActorSystem,
  c2: ActorRef,
  c21: ActorRef,
}

impl Fixture {
  fn new() -> Self {
    let mut system = ActorSystem::new("ActorSelectionSpec", Arc::new(ChannelBoundary::new()));
    let c2 = system.actor_of_named(Props::new(|| Parent), "c2").expect("c2 starts");
    system.run_until_idle();
    let c21 = system.resolve_actor_ref(&c2.path().with_child("c21"));
    Self { system, c2, c21 }
  }
}

fn hash_of(selection: &ActorSelection) -> u64 {
  let mut hasher = DefaultHasher::new();
  selection.hash(&mut hasher);
  hasher.finish()
}

#[test]
fn compare_equally() {
  let fixture = Fixture::new();
  let c21_hello = ActorSelection::from_path(fixture.c21.clone(), "../*/hello");
  let c2_hello = ActorSelection::from_path(fixture.c2.clone(), "../*/hello");
  let c21_hell = ActorSelection::from_path(fixture.c21.clone(), "../*/hell");

  assert_eq!(c21_hello, ActorSelection::from_path(fixture.c21.clone(), "../*/hello"));
  assert_eq!(hash_of(&c21_hello), hash_of(&ActorSelection::from_path(fixture.c21, "../*/hello")));
  assert_ne!(c2_hello, c21_hello);
  assert_ne!(hash_of(&c2_hello), hash_of(&c21_hello));
  assert_ne!(c21_hell, c21_hello);
  assert_ne!(hash_of(&c21_hell), hash_of(&c21_hello));
}

#[test]
fn print_nicely() {
  let fixture = Fixture::new();

  assert_eq!(
    ActorSelection::from_path(fixture.c21.clone(), "../*/hello").to_string(),
    alloc::format!(
      "ActorSelection[Anchor(fraktor://ActorSelectionSpec/user/c2/c21#{}), Path(/../*/hello)]",
      fixture.c21.uid()
    )
  );
}

#[test]
fn print_a_root_anchored_selection_without_a_uid() {
  let fixture = Fixture::new();

  assert_eq!(
    fixture.system.actor_selection(&fixture.c2.path()).to_string(),
    "ActorSelection[Anchor(fraktor://ActorSelectionSpec/), Path(/user/c2)]"
  );
}

#[test]
fn have_a_path_string_without_the_anchor() {
  let fixture = Fixture::new();

  assert_eq!(fixture.system.actor_selection(&fixture.c2.path()).path_string(), "/user/c2");
  assert_eq!(ActorSelection::from_path(fixture.c2.clone(), "../*/hello").path_string(), "/../*/hello");
  assert_eq!(ActorSelection::from_path(fixture.c2, "/").path_string(), "/");
}

#[test]
fn have_a_stringly_serializable_path() {
  let fixture = Fixture::new();

  assert_eq!(
    fixture.system.actor_selection(&fixture.c2.path()).to_serialization_format(),
    "fraktor://ActorSelectionSpec/user/c2"
  );
  assert_eq!(
    fixture.system.actor_selection(&fixture.c21.path()).to_serialization_format(),
    "fraktor://ActorSelectionSpec/user/c2/c21"
  );
  assert_eq!(
    ActorSelection::from_path(fixture.c2.clone(), "/").to_serialization_format(),
    "fraktor://ActorSelectionSpec/user/c2"
  );
  assert_eq!(
    ActorSelection::from_path(fixture.c2.clone(), "../*/hello").to_serialization_format(),
    "fraktor://ActorSelectionSpec/user/c2/../*/hello"
  );
  assert_eq!(
    ActorSelection::from_path(fixture.c2, "/../*/hello").to_serialization_format(),
    "fraktor://ActorSelectionSpec/user/c2/../*/hello"
  );
}

#[test]
fn a_selection_under_another_root_is_anchored_at_dead_letters_as_in_the_original() {
  let fixture = Fixture::new();
  let foreign = ActorPath::from_string("pekko://OtherSystem/user/c2").expect("a valid path");
  let selection = fixture.system.actor_selection(&foreign);

  assert_eq!(selection.anchor(), &fixture.system.dead_letters());
  assert_eq!(selection, ActorSelection::from_path(fixture.system.dead_letters(), "user/c2"));
  assert_eq!(selection.to_serialization_format(), "fraktor://ActorSelectionSpec/deadLetters/user/c2");
  assert_eq!(selection.to_string(), "ActorSelection[Anchor(fraktor://ActorSelectionSpec/deadLetters), Path(/user/c2)]");
}

#[test]
fn actor_selection_from_string_anchors_unparseable_and_foreign_addresses_at_dead_letters() {
  let fixture = Fixture::new();
  let dead = fixture.system.dead_letters();
  let expected_empty = ActorSelection::from_path(dead.clone(), "");

  for input in [
    "pekko://sys~tem@host:2552",
    "pekko://sys\u{00A1}tem@host:2552",
    "pekko://host.a1",
    "pekko://system@1a:2552",
    "pekko://system@1.2.3.4:2552",
    "pekko://",
    "pekko:///user/a",
    "pekko://sys:2552",
    "pekko://sys@host",
    "a b",
  ] {
    let selection = fixture.system.actor_selection_from_string(input);
    assert_eq!(selection.anchor(), &dead, "anchor mismatch for {input}");
    assert_eq!(selection, expected_empty, "selection mismatch for {input}");
    assert_eq!(
      selection.to_string(),
      "ActorSelection[Anchor(fraktor://ActorSelectionSpec/deadLetters), Path(/)]",
      "Display mismatch for {input}"
    );
  }

  let local = fixture.system.actor_selection_from_string("fraktor://ActorSelectionSpec/user/c2");
  assert_eq!(local, fixture.system.actor_selection(&fixture.c2.path()));
  assert_eq!(local.anchor().path().to_string_without_address(), "/");
}

#[test]
fn forward_to_selection_keeps_the_original_sender() {
  let mut fixture = Fixture::new();
  let senders = Arc::new(spin::Mutex::new(Vec::new()));
  let recorded = Arc::clone(&senders);
  let recorder = fixture
    .system
    .actor_of_named(Props::new(move || Recorder { senders: Arc::clone(&recorded) }), "recorder")
    .expect("recorder starts");
  let selection = fixture.system.actor_selection(&recorder.path());
  let relay = fixture.system.actor_of(Props::new(move || Relay { selection: selection.clone() }));

  relay.tell("hello", fixture.c2.clone());
  fixture.system.run_until_idle();

  assert_eq!(*senders.lock(), alloc::vec![fixture.c2.clone()]);
}

struct DeadLetterRecorder {
  recipients: Arc<spin::Mutex<Vec<String>>>,
}

impl Actor for DeadLetterRecorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      self.recipients.lock().push(letter.recipient().path().to_string_without_address());
    };
    Ok(())
  }
}

#[test]
fn a_string_path_with_a_trailing_slash_equals_the_selection_of_the_same_path() {
  let fixture = Fixture::new();

  assert_eq!(
    fixture.system.actor_selection_from_string("/user/c2/"),
    fixture.system.actor_selection(&fixture.c2.path())
  );
}

#[test]
fn a_string_path_with_a_fragment_to_a_missing_actor_reaches_dead_letters_without_the_fragment() {
  let mut fixture = Fixture::new();
  let recipients = Arc::new(spin::Mutex::new(Vec::new()));
  let recorded = Arc::clone(&recipients);
  let recorder = fixture.system.actor_of(Props::new(move || DeadLetterRecorder { recipients: Arc::clone(&recorded) }));
  assert!(
    fixture.system.event_stream().subscribe(
      Some(recorder),
      crate::kernel::event::EventClass::of::<crate::kernel::actor::dead_letter::DeadLetter>()
    ),
    "the recorder subscribes"
  );
  fixture.system.run_until_idle();

  fixture.system.actor_selection_from_string("/user/missing#1").tell("boom", fixture.c2.clone());
  fixture.system.run_until_idle();

  assert_eq!(*recipients.lock(), ["/user/missing"]);
}

struct Generations {
  system: ActorSystem,
  received: Arc<spin::Mutex<Vec<ActorRef>>>,
  dead: Arc<spin::Mutex<Vec<String>>>,
}

impl Generations {
  fn new() -> Self {
    let mut system = ActorSystem::new("ActorSelectionSpec", Arc::new(ChannelBoundary::new()));
    let dead = Arc::new(spin::Mutex::new(Vec::new()));
    let recorded = Arc::clone(&dead);
    let dead_recorder = system.actor_of(Props::new(move || DeadLetterRecorder { recipients: Arc::clone(&recorded) }));
    assert!(
      system.event_stream().subscribe(
        Some(dead_recorder),
        crate::kernel::event::EventClass::of::<crate::kernel::actor::dead_letter::DeadLetter>()
      ),
      "the dead letter recorder subscribes"
    );
    system.run_until_idle();
    Self { system, received: Arc::new(spin::Mutex::new(Vec::new())), dead }
  }

  fn recorder_props(&self) -> Props {
    let received = Arc::clone(&self.received);
    Props::new(move || Recorder { senders: Arc::clone(&received) })
  }

  fn send(&mut self, selection: &ActorSelection, sender: &ActorRef) {
    selection.tell("ping", sender.clone());
    self.system.run_until_idle();
  }
}

#[test]
fn an_addressed_string_path_reaches_the_actor_whose_uid_its_fragment_names() {
  let mut generations = Generations::new();
  let target = generations.system.actor_of_named(generations.recorder_props(), "target").expect("target starts");
  generations.system.run_until_idle();

  let selection = generations.system.actor_selection_from_string(&format!("{}#{}", target.path(), target.uid()));
  generations.send(&selection, &target);

  assert_eq!(generations.received.lock().as_slice(), core::slice::from_ref(&target));
  assert!(generations.dead.lock().is_empty());
}

#[test]
fn an_addressed_string_path_whose_fragment_names_another_uid_reaches_dead_letters() {
  let mut generations = Generations::new();
  let target = generations.system.actor_of_named(generations.recorder_props(), "target").expect("target starts");
  generations.system.run_until_idle();

  let selection = generations.system.actor_selection_from_string(&format!("{}#{}", target.path(), target.uid() + 1));
  generations.send(&selection, &target);

  assert!(generations.received.lock().is_empty());
  assert_eq!(*generations.dead.lock(), ["/user/target"]);
}

#[test]
fn a_relative_string_path_reaches_the_actor_whose_uid_its_fragment_names() {
  let mut generations = Generations::new();
  let target = generations.system.actor_of_named(generations.recorder_props(), "target").expect("target starts");
  generations.system.run_until_idle();

  let selection = generations.system.actor_selection_from_string(&format!("/user/target#{}", target.uid()));
  generations.send(&selection, &target);

  assert_eq!(generations.received.lock().as_slice(), core::slice::from_ref(&target));
  assert!(generations.dead.lock().is_empty());
}

#[test]
fn a_relative_string_path_whose_fragment_names_another_uid_reaches_dead_letters() {
  let mut generations = Generations::new();
  let target = generations.system.actor_of_named(generations.recorder_props(), "target").expect("target starts");
  generations.system.run_until_idle();

  let selection = generations.system.actor_selection_from_string(&format!("/user/target#{}", target.uid() + 1));
  generations.send(&selection, &target);

  assert!(generations.received.lock().is_empty());
  assert_eq!(*generations.dead.lock(), ["/user/target"]);
}

struct Selector {
  selections: Arc<spin::Mutex<Vec<ActorSelection>>>,
}

impl Actor for Selector {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.selections.lock().push(context.actor_selection_from_string("child"));
    Ok(())
  }
}

struct ParentOf {
  child: Props,
}

impl Actor for ParentOf {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.actor_of(self.child.clone(), "child").expect("child starts");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn a_selection_anchored_at_a_stopped_actor_does_not_reach_the_child_of_a_later_incarnation_at_the_same_path() {
  let mut generations = Generations::new();
  let selections = Arc::new(spin::Mutex::new(Vec::new()));
  let made = Arc::clone(&selections);
  let first = generations
    .system
    .actor_of_named(Props::new(move || Selector { selections: Arc::clone(&made) }), "anchor")
    .expect("the first anchor starts");
  first.tell("select", first.clone());
  generations.system.run_until_idle();
  let stale = selections.lock().pop().expect("the first anchor made a selection");
  generations.system.stop(&first);
  generations.system.run_until_idle();

  let child = generations.recorder_props();
  let second = generations
    .system
    .actor_of_named(Props::new(move || ParentOf { child: child.clone() }), "anchor")
    .expect("the name is free again");
  generations.system.run_until_idle();
  generations.send(&stale, &second);

  assert!(generations.received.lock().is_empty(), "the child of the later incarnation got the message");
  assert_eq!(*generations.dead.lock(), ["/user/anchor/child"]);
}

#[test]
fn a_selection_anchored_at_a_live_actor_reaches_its_child() {
  let mut generations = Generations::new();
  let selections = Arc::new(spin::Mutex::new(Vec::new()));
  let made = Arc::clone(&selections);
  let child = generations.recorder_props();
  let anchor = generations
    .system
    .actor_of_named(
      Props::new(move || SelectorParent { selections: Arc::clone(&made), child: child.clone() }),
      "anchor",
    )
    .expect("the anchor starts");
  anchor.tell("select", anchor.clone());
  generations.system.run_until_idle();
  let selection = selections.lock().pop().expect("the anchor made a selection");

  generations.send(&selection, &anchor);

  assert_eq!(generations.received.lock().as_slice(), core::slice::from_ref(&anchor));
  assert!(generations.dead.lock().is_empty());
}

struct SelectorParent {
  selections: Arc<spin::Mutex<Vec<ActorSelection>>>,
  child: Props,
}

impl Actor for SelectorParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.actor_of(self.child.clone(), "child").expect("child starts");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.selections.lock().push(context.actor_selection_from_string("child"));
    Ok(())
  }
}

/// The panic message names the reason alone: the text of the element must not
/// reach a log through it.
#[test]
fn a_string_path_whose_fragment_is_not_a_uid_fails_the_tell() {
  let mut generations = Generations::new();
  let target = generations.system.actor_of_named(generations.recorder_props(), "target").expect("target starts");
  generations.system.run_until_idle();

  for (selection, reason) in [
    (generations.system.actor_selection_from_string("/user/target#abc"), "invalid uid after # in selection element"),
    (
      ActorSelection::from_elements(target.clone(), ["a/b"]),
      "/ is a path separator and is not legal in ActorPath names",
    ),
  ] {
    let told = catch_unwind(AssertUnwindSafe(|| selection.tell("ping", target.clone())));
    let payload = told.expect_err("the tell panics");
    assert_eq!(payload.downcast_ref::<String>().map(String::as_str), Some(reason));
  }
}

/// Pekko throws out of `tell` here (`ActorSelection.scala:218-222`,
/// `ActorPath.scala:367-370`). `tell` returns no `Result` yet, and it must not
/// panic for a uid that no lookup reads (#3040).
#[test]
fn a_told_selection_with_a_bad_uid_that_no_lookup_reads_is_a_dead_letter() {
  let mut generations = Generations::new();
  let anchor = generations.system.actor_of_named(generations.recorder_props(), "p").expect("the anchor starts");
  generations.system.run_until_idle();

  for (elements, path) in [
    (vec!["missing", "child#bad"], "/user/p/missing/child"),
    (vec!["missing", "child#"], "/user/p/missing/child"),
    (vec!["z*#bad"], "/user/p/z*"),
    (vec!["..", "..", "temp", "child#bad"], "/temp/child"),
  ] {
    ActorSelection::from_elements(anchor.clone(), elements.iter()).tell("ping", anchor.clone());
    generations.system.run_until_idle();
    assert_eq!(core::mem::take(&mut *generations.dead.lock()), [path], "{elements:?}");
  }
  assert!(generations.received.lock().is_empty());
}

#[test]
fn a_told_identify_of_nobody_is_answered_whatever_the_elements_behind_it_are() {
  let mut fixture = Fixture::new();
  let answers = Arc::new(spin::Mutex::new(Vec::new()));
  let noted = Arc::clone(&answers);
  let asker = fixture.system.actor_of(Props::new(move || IdentityRecorder { answers: Arc::clone(&noted) }));

  for behind in ["child#bad", "a/b"] {
    let selection = ActorSelection::from_elements(fixture.c2.clone(), ["missing", behind]);
    selection.tell(Identify::new("who"), asker.clone());
    fixture.system.run_until_idle();
    assert_eq!(core::mem::take(&mut *answers.lock()), [false], "{behind}");
  }
}

/// Notes for each answer whether it names an actor.
struct IdentityRecorder {
  answers: Arc<spin::Mutex<Vec<bool>>>,
}

impl Actor for IdentityRecorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(identity) = message.downcast_ref::<ActorIdentity>() {
      self.answers.lock().push(identity.actor_ref().is_some());
    }
    Ok(())
  }
}

#[test]
fn from_path_and_from_elements_normalize_slashes_and_empty_segments() {
  let fixture = Fixture::new();
  let from_rel = ActorSelection::from_path(fixture.c21.clone(), "../*/hello");
  let from_abs = ActorSelection::from_path(fixture.c21.clone(), "/../*/hello/");
  let from_repeated = ActorSelection::from_path(fixture.c21.clone(), "//..///*///hello//");
  let from_iter = ActorSelection::from_elements(fixture.c21.clone(), ["", "..", "", "*", "hello", ""]);

  assert_eq!(from_rel, from_abs);
  assert_eq!(from_rel, from_repeated);
  assert_eq!(from_rel, from_iter);
  assert_eq!(hash_of(&from_rel), hash_of(&from_abs));
  assert_eq!(hash_of(&from_rel), hash_of(&from_iter));

  let empty_a = ActorSelection::from_path(fixture.c2.clone(), "");
  let empty_b = ActorSelection::from_path(fixture.c2.clone(), "///");
  let empty_c = ActorSelection::from_elements(fixture.c2, ["", ""]);
  assert_eq!(empty_a, empty_b);
  assert_eq!(empty_a, empty_c);
  assert_eq!(empty_a.to_serialization_format(), "fraktor://ActorSelectionSpec/user/c2");
}

#[test]
fn from_path_does_not_keep_system_tables_alive_after_drop() {
  let (c2, selection, weak_tables) = {
    let fixture = Fixture::new();
    let weak = Arc::downgrade(&fixture.c2.system_tables().expect("an actor reaches its system"));
    let selection = ActorSelection::from_path(fixture.c2.clone(), "../*/hello");
    (fixture.c2, selection, weak)
  };

  assert!(weak_tables.upgrade().is_none(), "holding ActorRef and ActorSelection must not leak SharedTables");
  assert!(c2.system_tables().is_none());
  assert_eq!(selection.to_serialization_format(), "fraktor://ActorSelectionSpec/user/c2/../*/hello");

  let rebuilt = ActorSelection::from_path(c2.clone(), "/../*/hello");
  assert_eq!(selection, rebuilt);
  assert_eq!(
    rebuilt.to_string(),
    format!("ActorSelection[Anchor(fraktor://ActorSelectionSpec/user/c2#{}), Path(/../*/hello)]", c2.uid())
  );
  rebuilt.tell("after-drop", c2);
}

#[test]
fn from_path_works_from_guardian_and_upgraded_weak_ref() {
  let mut generations = Generations::new();
  let target = generations.system.actor_of_named(generations.recorder_props(), "target").expect("target starts");
  generations.system.run_until_idle();

  let user_guardian = generations.system.resolve_actor_ref(&target.path().parent());
  let from_guardian = ActorSelection::from_path(user_guardian, "target");
  generations.send(&from_guardian, &target);
  assert_eq!(generations.received.lock().len(), 1);

  let upgraded = target.downgrade().upgrade().expect("target is still alive");
  let from_upgraded = ActorSelection::from_path(upgraded, "../target");
  generations.send(&from_upgraded, &target);
  assert_eq!(generations.received.lock().len(), 2);
}

#[test]
fn from_path_with_empty_path_delivers_directly_to_isolated_anchor() {
  let received = Arc::new(spin::Mutex::new(Vec::new()));
  let taken = Arc::clone(&received);
  let function = FunctionBoundary::taking_envelopes(move |envelope| taken.lock().push(envelope));
  let path = ActorPath::from_string("fraktor://Isolated/user/a").expect("valid path");
  let anchor = ActorRef::new(1, 0, path, Arc::new(function));

  ActorSelection::from_path(anchor.clone(), "").tell("direct", anchor.clone());

  let envelope = received.lock().pop().expect("empty path delivers directly to anchor");
  assert!(received.lock().is_empty());
  let (recipient, message, _) = envelope.into_parts();
  assert_eq!(recipient.as_ref(), Some(&anchor));
  assert_eq!(message.downcast_ref::<&str>(), Some(&"direct"));
}

struct SelfRecorder {
  seen: Arc<spin::Mutex<Vec<ActorRef>>>,
  child: Option<Props>,
}

impl Actor for SelfRecorder {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(child) = self.child.clone() {
      context.actor_of(child, "c").expect("the child starts");
    };
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.seen.lock().push(context.self_ref());
    Ok(())
  }
}

/// A parent `/user/p` whose child `c` records itself, as `SelfRecorder` does.
fn spawn_family(generations: &mut Generations, seen: &Arc<spin::Mutex<Vec<ActorRef>>>) -> (ActorRef, ActorRef) {
  let child_seen = Arc::clone(seen);
  let child = Props::new(move || SelfRecorder { seen: Arc::clone(&child_seen), child: None });
  let parent_seen = Arc::clone(seen);
  let parent = generations
    .system
    .actor_of_named(
      Props::new(move || SelfRecorder { seen: Arc::clone(&parent_seen), child: Some(child.clone()) }),
      "p",
    )
    .expect("the parent starts");
  generations.system.run_until_idle();
  let child = generations.system.resolve_actor_ref(&parent.path().with_child("c"));
  (parent, child)
}

#[test]
fn a_selection_from_a_stopped_anchor_reaches_its_living_parent_and_dead_letters_below_it() {
  let mut generations = Generations::new();
  let seen = Arc::new(spin::Mutex::new(Vec::new()));
  let (parent, child) = spawn_family(&mut generations, &seen);
  generations.system.stop(&child);
  generations.system.run_until_idle();

  generations.send(&ActorSelection::from_path(child.clone(), ".."), &parent);
  assert_eq!(seen.lock().as_slice(), core::slice::from_ref(&parent));
  assert!(generations.dead.lock().is_empty());

  generations.send(&ActorSelection::from_path(child.clone(), "x"), &parent);
  generations.send(&ActorSelection::from_path(child.clone(), "*"), &parent);
  assert_eq!(seen.lock().len(), 1);
  assert_eq!(*generations.dead.lock(), ["/user/p/c/x", "/user/p/c/*"]);
}

#[test]
fn a_selection_from_a_stopped_anchor_does_not_reach_a_later_incarnation_of_its_parent() {
  let mut generations = Generations::new();
  let seen = Arc::new(spin::Mutex::new(Vec::new()));
  let (first, stale) = spawn_family(&mut generations, &seen);
  generations.system.stop(&first);
  generations.system.run_until_idle();
  let (second, later_child) = spawn_family(&mut generations, &seen);
  assert_ne!(stale, later_child);

  generations.send(&ActorSelection::from_path(stale.clone(), ".."), &second);
  generations.send(&ActorSelection::from_path(stale.clone(), "../c"), &second);
  generations.send(&ActorSelection::from_path(stale, "../*"), &second);

  assert!(seen.lock().is_empty(), "a later incarnation got the message: {:?}", seen.lock());
  assert_eq!(generations.dead.lock().len(), 3);
}

#[test]
fn a_selection_from_a_stopped_anchor_with_an_empty_path_reaches_dead_letters() {
  let mut generations = Generations::new();
  let seen = Arc::new(spin::Mutex::new(Vec::new()));
  let (parent, child) = spawn_family(&mut generations, &seen);
  generations.system.stop(&child);
  generations.system.run_until_idle();

  generations.send(&ActorSelection::from_path(child, ""), &parent);

  assert!(seen.lock().is_empty());
  assert_eq!(*generations.dead.lock(), ["/user/p/c"]);
}

#[test]
fn a_selection_from_a_router_head_reaches_its_routees() {
  let mut generations = Generations::new();
  let seen = Arc::new(spin::Mutex::new(Vec::new()));
  let routee_seen = Arc::clone(&seen);
  let routee = Props::new(move || SelfRecorder { seen: Arc::clone(&routee_seen), child: None });
  let router = generations
    .system
    .actor_of_named(routee.with_router(RouterConfig::new(PoolKind::RoundRobin, 2)), "router")
    .expect("the router starts");
  generations.system.run_until_idle();

  generations.send(&ActorSelection::from_path(router.clone(), "*"), &router);

  assert_eq!(seen.lock().len(), 2);
  assert!(generations.dead.lock().is_empty());
}

#[test]
fn the_first_actor_of_a_fresh_system_keeps_the_user_guardian_as_its_parent_after_it_stopped() {
  let mut system = ActorSystem::new("FreshParent", Arc::new(ChannelBoundary::new()));
  let first = system.actor_of_named(Props::new(|| NoOp), "first").expect("the first actor starts");
  system.run_until_idle();
  system.stop(&first);
  system.run_until_idle();

  let parent = first.parent_if_live().expect("the user guardian was created before the first actor");
  assert_eq!(parent.path(), first.path().parent());
}

#[test]
fn a_selection_from_a_path_that_resolved_to_no_actor_reaches_dead_letters_instead_of_walking() {
  let mut generations = Generations::new();
  let seen = Arc::new(spin::Mutex::new(Vec::new()));
  let (parent, _child) = spawn_family(&mut generations, &seen);
  let missing = generations.system.resolve_actor_ref(&parent.path().with_child("missing"));

  generations.send(&ActorSelection::from_path(missing.clone(), ".."), &parent);
  generations.send(&ActorSelection::from_path(missing, "../c"), &parent);

  assert!(seen.lock().is_empty(), "an actor got a message through a missing anchor: {:?}", seen.lock());
  assert_eq!(*generations.dead.lock(), ["/user/p/missing", "/user/p/missing"]);
}

#[test]
fn empty_local_anchor_with_elements_preserves_dead_letter_and_suppressed_recipient() {
  struct SuppressedRecorder {
    recipients: Arc<spin::Mutex<Vec<String>>>,
  }
  impl Actor for SuppressedRecorder {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(suppressed) = message.downcast_ref::<SuppressedDeadLetter>() {
        self.recipients.lock().push(suppressed.recipient().path().to_string_without_address());
      }
      Ok(())
    }
  }

  let mut generations = Generations::new();
  let suppressed_recipients = Arc::new(spin::Mutex::new(Vec::new()));
  let recorded = Arc::clone(&suppressed_recipients);
  let suppressed_recorder =
    generations.system.actor_of(Props::new(move || SuppressedRecorder { recipients: Arc::clone(&recorded) }));
  assert!(
    generations.system.event_stream().subscribe(Some(suppressed_recorder), EventClass::of::<SuppressedDeadLetter>()),
    "the suppressed dead letter recorder subscribes"
  );
  generations.system.run_until_idle();

  let seen = Arc::new(spin::Mutex::new(Vec::new()));
  let (parent, _child) = spawn_family(&mut generations, &seen);
  let missing = generations.system.resolve_actor_ref(&parent.path().with_child("missing"));

  let selection = ActorSelection::from_path(missing.clone(), "child");
  selection.tell(PoisonPill, parent.clone());
  let inner_dead = DeadLetter::new("nested", parent.clone(), missing);
  selection.tell(inner_dead, parent.clone());
  selection.tell("ping", parent);
  generations.system.run_until_idle();

  assert!(seen.lock().is_empty(), "no actor should receive messages through a missing anchor");
  assert_eq!(*suppressed_recipients.lock(), ["/user/p/missing"]);
  assert_eq!(*generations.dead.lock(), ["/user/p/missing", "/user/p/missing"]);
}
#[cfg(feature = "blocking-api")]
#[test]
fn a_selection_from_an_ask_reply_address_completes_the_ask_with_the_selection_of_the_remaining_path() {
  let mut generations = Generations::new();
  let askee = generations.system.actor_of_named(generations.recorder_props(), "askee").expect("the askee starts");
  generations.system.run_until_idle();
  let answer = askee.ask("question");
  generations.system.run_until_idle();
  let reply_address = generations.received.lock().pop().expect("the askee saw the reply address");

  generations.send(&ActorSelection::from_path(reply_address, "x/y"), &askee);

  let reply = answer.try_await_result(Duration::ZERO).expect("the selection completed the ask");
  let selection = reply.downcast_ref::<ActorSelectionMessage>().expect("the ask completed with the selection");
  assert_eq!(selection.elements(), [SelectionPathElement::parse("x"), SelectionPathElement::parse("y")]);
  assert_eq!(selection.message().downcast_ref::<&str>(), Some(&"ping"));
  assert!(generations.dead.lock().is_empty(), "a dead letter: {:?}", generations.dead.lock());
}

#[test]
fn a_function_reference_on_the_path_gets_the_selection_of_the_remaining_path() {
  let mut generations = Generations::new();
  let seen = Arc::new(spin::Mutex::new(Vec::new()));
  let (parent, _child) = spawn_family(&mut generations, &seen);
  let got = Arc::new(spin::Mutex::new(Vec::new()));
  let recorded = Arc::clone(&got);
  let function = Executor::lend(generations.system.executor_for_test(), |executor| {
    executor.add_function_ref(&parent, move |_, message: Message| {
      if let Some(selection) = message.downcast_ref::<ActorSelectionMessage>() {
        recorded.lock().push(selection.elements().to_vec());
      }
    })
  })
  .as_actor_ref();

  generations.send(&ActorSelection::from_path(function.clone(), "x"), &parent);
  generations.send(&ActorSelection::from_path(function.clone(), ".."), &parent);
  generations.send(&ActorSelection::from_path(parent.clone(), &format!("{}/y", function.path().name())), &parent);

  assert_eq!(*got.lock(), ["x", "..", "y"].map(|text| [SelectionPathElement::parse(text)]));
  assert!(seen.lock().is_empty(), "an actor got the message: {:?}", seen.lock());
  assert!(generations.dead.lock().is_empty(), "a dead letter: {:?}", generations.dead.lock());
}

#[test]
fn a_selection_from_dead_letters_with_a_non_empty_path_is_one_dead_letter_to_dead_letters() {
  let mut generations = Generations::new();
  let dead_letters = generations.system.dead_letters();

  generations.send(&ActorSelection::from_path(dead_letters.clone(), "x"), &dead_letters);

  assert_eq!(*generations.dead.lock(), ["/deadLetters"]);
}

#[test]
fn a_non_empty_dead_letter_selection_wraps_a_dead_letter_payload_in_an_outer_dead_letter() {
  let mut generations = Generations::new();
  let dead_letters = generations.system.dead_letters();
  let actor_a = generations.system.actor_of_named(Props::new(|| NoOp), "actor-a").expect("actor-a starts");
  let actor_b = generations.system.actor_of_named(Props::new(|| NoOp), "actor-b").expect("actor-b starts");
  let actor_c = generations.system.actor_of_named(Props::new(|| NoOp), "actor-c").expect("actor-c starts");
  generations.system.run_until_idle();

  let letters: Arc<spin::Mutex<Vec<DeadLetter>>> = Arc::new(spin::Mutex::new(Vec::new()));
  let recorded = Arc::clone(&letters);
  let observer = generations.system.function_ref("deadLetterCapture", move |_, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      recorded.lock().push(letter.clone());
    }
  });
  assert!(generations.system.event_stream().subscribe(Some(observer), EventClass::of::<DeadLetter>()));

  let nested = DeadLetter::new("nested", actor_a.clone(), actor_b.clone());
  ActorSelection::from_path(dead_letters.clone(), "child").tell(nested.clone(), actor_c.clone());
  ActorSelection::from_path(dead_letters.clone(), "").tell(nested, actor_c.clone());
  generations.system.run_until_idle();

  let captured = letters.lock();
  assert_eq!(captured.len(), 2, "expected outer DeadLetter for nonempty path and direct DeadLetter for empty path");

  let nonempty = &captured[0];
  assert_eq!(nonempty.sender(), &actor_c, "nonempty dead-letter selection must preserve the selection sender");
  assert_eq!(nonempty.recipient(), &dead_letters, "nonempty dead-letter selection must target deadLetters");
  let inner = nonempty
    .message()
    .downcast_ref::<DeadLetter>()
    .expect("nonempty dead-letter selection must wrap the DeadLetter payload in an outer DeadLetter");
  assert_eq!(inner.message().downcast_ref::<&str>(), Some(&"nested"));
  assert_eq!(inner.sender(), &actor_a);
  assert_eq!(inner.recipient(), &actor_b);

  let empty = &captured[1];
  assert_eq!(empty.sender(), &actor_a, "empty dead-letter selection must republish the original DeadLetter sender");
  assert_eq!(
    empty.recipient(),
    &actor_b,
    "empty dead-letter selection must republish the original DeadLetter recipient"
  );
  assert_eq!(empty.message().downcast_ref::<&str>(), Some(&"nested"));
}

#[test]
fn parent_of_a_stopped_child_does_not_return_a_later_parent_incarnation_with_an_earlier_id() {
  use crate::kernel::executor::function_ref::FunctionRefState;
  use crate::kernel::sync::SpinLockFactory;

  let system = ActorSystem::new("ParentInterleave", Arc::new(ChannelBoundary::new()));
  let user_path = system.dead_letters().path().root().with_child("user");
  let p_path = user_path.with_child("p");
  let c_path = p_path.with_child("c");
  let boundary = Arc::new(FunctionBoundary::ignoring());
  let route: SystemRoute = Arc::new(|_, _| {});

  let p1_state = Arc::new(FunctionRefState::new(&SpinLockFactory));
  let p1 = ActorRef::new(100, 1, p_path.clone(), Arc::clone(&boundary))
    .with_system_route(Arc::clone(&route))
    .with_function_ref_state(Arc::clone(&p1_state));

  // p2 draws its identifier (101) on another thread before p1 creates c (102).
  let p2_state = Arc::new(FunctionRefState::new(&SpinLockFactory));
  let _p2 = ActorRef::new(101, 2, p_path, Arc::clone(&boundary))
    .with_system_route(Arc::clone(&route))
    .with_function_ref_state(p2_state);
  let c = ActorRef::new(102, 3, c_path, boundary).with_system_route(route).with_parent(&p1);
  assert_eq!(c.parent_if_live(), Some(p1), "c names p1 while p1 is registered");

  let _ = p1_state.take_on_stop();
  assert_eq!(c.parent_if_live(), None, "stopped child c resolved .. to the later incarnation p2");
}

#[cfg(feature = "test-support")]
#[test]
fn a_selection_from_a_stopped_child_does_not_reach_a_later_parent_that_drew_its_id_before_the_child() {
  let mut generations = Generations::new();
  let seen = Arc::new(spin::Mutex::new(Vec::new()));
  let child_seen = Arc::clone(&seen);
  let child = Props::new(move || SelfRecorder { seen: Arc::clone(&child_seen), child: None });
  let parent_seen = Arc::clone(&seen);
  let family = Props::new(move || SelfRecorder { seen: Arc::clone(&parent_seen), child: Some(child.clone()) });
  let first = generations.system.actor_of_named(family.clone(), "p").expect("the first parent starts");
  // The second incarnation draws its identifier before the first one
  // creates its child, as a creation on another thread does.
  Executor::lend(generations.system.executor_for_test(), |executor| {
    executor.draw_actor_id_ahead(first.path());
  });
  generations.system.run_until_idle();
  let stale = generations.system.resolve_actor_ref(&first.path().with_child("c"));
  generations.system.stop(&first);
  generations.system.run_until_idle();
  let second = generations.system.actor_of_named(family, "p").expect("the second parent starts");
  generations.system.run_until_idle();
  assert_ne!(first, second);

  generations.send(&ActorSelection::from_path(stale.clone(), ".."), &second);
  generations.send(&ActorSelection::from_path(stale.clone(), "../c"), &second);
  generations.send(&ActorSelection::from_path(stale, "../.."), &second);

  assert!(seen.lock().is_empty(), "a later incarnation got the message: {:?}", seen.lock());
  assert_eq!(generations.dead.lock().len(), 3);
}

#[test]
fn every_kind_of_created_actor_records_the_actor_that_created_it() {
  let mut generations = Generations::new();
  let seen = Arc::new(spin::Mutex::new(Vec::new()));
  let (parent, child) = spawn_family(&mut generations, &seen);
  let router = generations
    .system
    .actor_of_named(Props::new(|| NoOp).with_router(RouterConfig::new(PoolKind::RoundRobin, 2)), "router")
    .expect("the router starts");
  generations.system.run_until_idle();
  let system = &mut generations.system;
  let root = system.dead_letters().path().parent();
  let user = system.resolve_actor_ref(&root.with_child("user"));
  let system_guardian = system.resolve_actor_ref(&root.with_child("system"));
  let routees = router.children();
  let function =
    Executor::lend(system.executor_for_test(), |executor| executor.add_function_ref(&parent, |_, _| {})).as_actor_ref();
  let system_function = system.function_ref("probe", |_, _| {});

  assert_eq!(parent.parent_key(), Some(user.key()), "a top-level actor");
  assert_eq!(child.parent_key(), Some(parent.key()), "a child");
  assert_eq!(router.parent_key(), Some(user.key()), "a router head");
  assert_eq!(routees.len(), 2);
  for routee in &routees {
    assert_eq!(routee.parent_key(), Some(router.key()), "a pool routee");
  }
  assert_eq!(function.parent_key(), Some(parent.key()), "a function reference");
  assert_eq!(system_function.parent_key(), Some(system_guardian.key()), "a system function reference");
  for guardian in [&user, &system_guardian] {
    assert_eq!(guardian.parent_key(), None, "a guardian is made with the system and records none");
    assert_eq!(guardian.path().parent(), root, "a guardian stands below the root, where one cell is");
  }
}
