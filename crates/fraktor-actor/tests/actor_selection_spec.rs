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

// Ported from Pekko (Apache Pekko, actor-tests):
//   actor-tests/src/test/scala/org/apache/pekko/actor/ActorSelectionSpec.scala
//   (Pekko v2.0.0)
// The case map is docs/goals/issue-1269-selection-death-watch-specs.md.

use core::any::Any;
use core::hash::{Hash, Hasher};
use core::time::Duration;
use std::collections::hash_map::DefaultHasher;
use std::time::Instant;

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, ActorIdentity, ActorSelection, DeadLetter, Identify, PoisonPill, Props, Terminated,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "ActorSelectionSpec";

// Original: `final case class Create(child: String)`.
#[derive(Clone, Debug)]
struct Create(String);

// Original: `final case class SelectString(path: String) extends Query`.
#[derive(Clone, Debug)]
struct SelectString(String);

// Original: `final case class SelectPath(path: ActorPath) extends Query`.
#[derive(Clone, Debug)]
struct SelectPath(ActorPath);

// Original: `final case class GetSender(to: ActorRef) extends Query`.
#[derive(Clone, Debug)]
struct GetSender(ActorRef);

// Original: `final case class Forward(path: String, msg: Any) extends Query`.
#[derive(Clone, Debug)]
struct Forward(String, &'static str);

// Original: `class Node extends Actor`.
struct Node;

fn node_props() -> Props {
  Props::new(|| Node)
}

impl Actor for Node {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let sender = context.sender();
    if let Some(Create(name)) = message.downcast_ref::<Create>() {
      let child = context.actor_of(node_props(), name).expect("the child name is free");
      context.tell(&sender, child);
      return Ok(());
    }
    if let Some(SelectString(path)) = message.downcast_ref::<SelectString>() {
      let selection = context.actor_selection_from_string(path);
      context.tell(&sender, selection);
      return Ok(());
    }
    if let Some(SelectPath(path)) = message.downcast_ref::<SelectPath>() {
      let selection = context.actor_selection(path);
      context.tell(&sender, selection);
      return Ok(());
    }
    if let Some(GetSender(to)) = message.downcast_ref::<GetSender>() {
      context.tell(to, sender);
      return Ok(());
    }
    if let Some(Forward(path, msg)) = message.downcast_ref::<Forward>() {
      let selection = context.actor_selection_from_string(path);
      selection.forward(Message::new(*msg), context);
      return Ok(());
    }
    context.tell(&sender, message);
    Ok(())
  }
}

// The original's spec body: `c1`, `c2`, `c21`, `user`, `syst`, `root` and
// `idProbe`.
struct Fixture {
  spec: FraktorSpec,
  c1: ActorRef,
  c2: ActorRef,
  c21: ActorRef,
  id_probe: TestProbe,
}

impl Fixture {
  fn new() -> Self {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let c1 = spec.system_mut().actor_of_named(node_props(), "c1").expect("c1 is free");
    let c2 = spec.system_mut().actor_of_named(node_props(), "c2").expect("c2 is free");
    let c21 = ask_create(&spec, &c2, "c21");
    let id_probe = TestProbe::new(spec.system_mut());
    Self { spec, c1, c2, c21, id_probe }
  }

  fn timeout(&self) -> Duration {
    self.spec.test_kit_settings().default_timeout().duration()
  }

  fn dilated(&self, duration: Duration) -> Duration {
    self.spec.test_kit_settings().dilated(duration)
  }

  // Original: `system / name`, the path below the user guardian.
  fn user_path(&self) -> ActorPath {
    self.root_path().with_child("user")
  }

  fn root_path(&self) -> ActorPath {
    self.spec.system().dead_letters().path().parent()
  }

  fn selection(&self, path: &ActorPath) -> ActorSelection {
    self.spec.system().actor_selection(path)
  }

  // Original: `def identify(selection: ActorSelection): Option[ActorRef]`. The
  // selection answers the same through `Identify`, `?` and `resolveOne`.
  fn identify(&mut self, selection: &ActorSelection) -> Option<ActorRef> {
    selection.tell(Identify::new(selection.clone()), self.id_probe.ref_handle());
    let identity = self.id_probe.expect_msg_type::<ActorIdentity>();
    assert_eq!(identity.correlation_id().downcast_ref::<ActorSelection>(), Some(selection));
    let result = identity.actor_ref().cloned();

    let asked = selection.ask(Identify::new(selection.clone())).await_result(self.timeout());
    let asked = asked.downcast_ref::<ActorIdentity>().expect("the answer is an ActorIdentity");
    assert_eq!(asked.actor_ref().cloned(), result);
    assert_eq!(asked.correlation_id().downcast_ref::<ActorSelection>(), Some(selection));

    let resolved = selection.resolve_one(Timeout::new(self.timeout())).try_await_result(self.timeout()).ok();
    assert_eq!(resolved, result);

    result
  }

  fn identify_path(&mut self, path: &ActorPath) -> Option<ActorRef> {
    let selection = self.selection(path);
    self.identify(&selection)
  }

  fn identify_str(&mut self, path: &str) -> Option<ActorRef> {
    let selection = self.spec.system().actor_selection_from_string(path);
    self.identify(&selection)
  }

  // Original: `sysImpl.guardian`, `sysImpl.systemGuardian` and
  // `sysImpl.lookupRoot`, the actors at `/user`, `/system` and `/`.
  fn user(&self) -> ActorRef {
    self.spec.system().resolve_actor_ref(&self.user_path())
  }

  fn syst(&self) -> ActorRef {
    self.spec.system().resolve_actor_ref(&self.root_path().with_child("system"))
  }

  fn root(&self) -> ActorRef {
    self.spec.system().resolve_actor_ref(&self.root_path())
  }

  fn all(&self) -> [ActorRef; 3] {
    [self.c1.clone(), self.c2.clone(), self.c21.clone()]
  }

  // Original: `def askNode(node: ActorRef, query: Query): Option[ActorRef]`.
  fn ask_node<Q: Any + Send + Sync>(&mut self, node: &ActorRef, query: Q) -> Option<ActorRef> {
    let reply = node.ask(query).await_result(self.timeout());
    if let Some(reference) = reply.downcast_ref::<ActorRef>() {
      return Some(reference.clone());
    }
    let selection =
      reply.downcast_ref::<ActorSelection>().cloned().expect("the node answers with a reference or a selection");
    self.identify(&selection)
  }
}

// Original: `path.elements`.
fn elements(reference: &ActorRef) -> Vec<String> {
  reference.path().elements()
}

fn ask_create(spec: &FraktorSpec, parent: &ActorRef, name: &str) -> ActorRef {
  let timeout = spec.test_kit_settings().default_timeout().duration();
  let reply = parent.ask(Create(name.to_string())).await_result(timeout);
  reply.downcast_ref::<ActorRef>().cloned().expect("the node answers with the child")
}

// --- "An ActorSystem must" ---

// "select actors by their path"
#[test]
fn an_actor_system_selects_actors_by_their_path() {
  let mut f = Fixture::new();
  let (c1, c2, c21) = (f.c1.clone(), f.c2.clone(), f.c21.clone());
  assert_eq!(f.identify_path(&c1.path()), Some(c1.clone()));
  assert_eq!(f.identify_path(&c2.path()), Some(c2.clone()));
  assert_eq!(f.identify_path(&c21.path()), Some(c21.clone()));
  let user = f.user_path();
  assert_eq!(f.identify_path(&user.with_child("c1")), Some(c1));
  assert_eq!(f.identify_path(&user.with_child("c2")), Some(c2));
  assert_eq!(f.identify_path(&user.with_child("c2").with_child("c21")), Some(c21.clone()));
  // Original: `system.child("c2").child("c21")`, `system / Seq("c2", "c21")` and
  // `system.descendant(Seq("c2", "c21").asJava)`, which all build this path.
  let descendant = ["c2", "c21"].iter().fold(user, |path, name| path.with_child(name));
  assert_eq!(f.identify_path(&descendant), Some(c21));
  f.spec.terminate();
}

// "take actor incarnation into account when comparing actor references"
#[test]
fn an_actor_system_takes_actor_incarnation_into_account_when_comparing_actor_references() {
  let mut f = Fixture::new();
  let name = "abcdefg";
  let a1 = f.spec.system_mut().actor_of_named(node_props(), name).expect("the name is free");
  f.spec.test_kit_mut().watch(&a1);
  a1.tell(PoisonPill, f.spec.system().dead_letters());
  assert_eq!(f.spec.expect_msg_type::<Terminated>().target(), &a1);

  // Not equal because it is terminated.
  assert_eq!(f.identify_path(&a1.path()), None);

  // Wait till the path is freed.
  let deadline = Instant::now() + f.timeout();
  while f.spec.system().resolve_actor_ref(&a1.path()) == a1 {
    assert!(Instant::now() < deadline, "the path of {a1} is not freed");
    f.spec.system_mut().run_until_idle();
  }

  let a2 = f.spec.system_mut().actor_of_named(node_props(), name).expect("the name is free again");
  assert_eq!(a2.path(), a1.path());
  assert_eq!(a2.path().to_string(), a1.path().to_string());
  assert_ne!(a2, a1);
  assert_ne!(a2.to_string(), a1.to_string());

  f.spec.test_kit_mut().watch(&a2);
  a2.tell(PoisonPill, f.spec.system().dead_letters());
  assert_eq!(f.spec.expect_msg_type::<Terminated>().target(), &a2);
  f.spec.terminate();
}

// "select actors by their string path representation"
#[test]
fn an_actor_system_selects_actors_by_their_string_path_representation() {
  let mut f = Fixture::new();
  for reference in f.all() {
    assert_eq!(f.identify_str(&reference.path().to_string()), Some(reference.clone()));
  }
  for reference in f.all() {
    assert_eq!(f.identify_str(&reference.path().to_string_without_address()), Some(reference.clone()));
  }
  f.spec.terminate();
}

// "select actors by their root-anchored relative path"
#[test]
fn an_actor_system_selects_actors_by_their_root_anchored_relative_path() {
  let mut f = Fixture::new();
  for reference in f.all() {
    assert_eq!(f.identify_str(&reference.path().to_string_without_address()), Some(reference.clone()));
  }
  f.spec.terminate();
}

// "select actors by their relative path"
#[test]
fn an_actor_system_selects_actors_by_their_relative_path() {
  let mut f = Fixture::new();
  for reference in f.all() {
    assert_eq!(f.identify_str(&elements(&reference).join("/")), Some(reference.clone()));
  }
  f.spec.terminate();
}

// "select system-generated actors"
#[test]
fn an_actor_system_selects_system_generated_actors() {
  let mut f = Fixture::new();
  let (user, syst, root) = (f.user(), f.syst(), f.root());
  assert_eq!(f.identify_str("/user"), Some(user.clone()));
  assert_eq!(f.identify_str("/system"), Some(syst.clone()));
  assert_eq!(f.identify_path(&syst.path()), Some(syst.clone()));
  assert_eq!(f.identify_str(&syst.path().to_string_without_address()), Some(syst.clone()));
  assert_eq!(f.identify_str("/"), Some(root.clone()));
  assert_eq!(f.identify_str(""), Some(root.clone()));
  // Original: `RootActorPath(root.path.address)`.
  assert_eq!(f.identify_path(&f.root_path()), Some(root.clone()));
  assert_eq!(f.identify_str(".."), Some(root.clone()));
  assert_eq!(f.identify_path(&root.path()), Some(root.clone()));
  assert_eq!(f.identify_str(&root.path().to_string_without_address()), Some(root));
  assert_eq!(f.identify_str("user"), Some(user.clone()));
  assert_eq!(f.identify_str("system"), Some(syst.clone()));
  assert_eq!(f.identify_str("user/"), Some(user));
  assert_eq!(f.identify_str("system/"), Some(syst));
  f.spec.terminate();
}

// "return ActorIdentity(None), respectively, for non-existing paths, and deadLetters"
#[test]
fn an_actor_system_returns_actor_identity_none_for_non_existing_paths_and_dead_letters() {
  let mut f = Fixture::new();
  assert_eq!(f.identify_str("a/b/c"), None);
  assert_eq!(f.identify_str("a/b/c"), None);
  assert_eq!(f.identify_str("pekko://all-systems/Nobody"), None);
  assert_eq!(f.identify_str("pekko://all-systems/user"), None);
  assert_eq!(f.identify_path(&f.user_path().with_child("hallo")), None);
  assert_eq!(f.identify_str("foo://user"), None);
  assert_eq!(f.identify_str("/deadLetters"), None);
  assert_eq!(f.identify_str("deadLetters"), None);
  assert_eq!(f.identify_str("deadLetters/"), None);
  f.spec.terminate();
}

// --- "An ActorContext must" ---

// "select actors by their path"
#[test]
fn an_actor_context_selects_actors_by_their_path() {
  let mut f = Fixture::new();
  for looker in f.all() {
    for target in f.all() {
      assert_eq!(f.ask_node(&looker, SelectPath(target.path())), Some(target.clone()));
    }
  }
  f.spec.terminate();
}

// "select actors by their string path representation"
#[test]
fn an_actor_context_selects_actors_by_their_string_path_representation() {
  let mut f = Fixture::new();
  for looker in f.all() {
    for target in f.all() {
      let path = target.path().to_string_without_address();
      assert_eq!(f.ask_node(&looker, SelectString(path.clone())), Some(target.clone()));
      // With a trailing `/`.
      assert_eq!(f.ask_node(&looker, SelectString(format!("{path}/"))), Some(target.clone()));
    }
  }
  f.spec.terminate();
}

// "select actors by their root-anchored relative path"
#[test]
fn an_actor_context_selects_actors_by_their_root_anchored_relative_path() {
  let mut f = Fixture::new();
  for looker in f.all() {
    for target in f.all() {
      let anchored = target.path().to_string_without_address();
      assert_eq!(f.ask_node(&looker, SelectString(anchored)), Some(target.clone()));
      let slashed = format!("/{}/", elements(&target).join("/"));
      assert_eq!(f.ask_node(&looker, SelectString(slashed)), Some(target.clone()));
    }
  }
  f.spec.terminate();
}

fn check_relative(f: &mut Fixture, looker: &ActorRef, result: &ActorRef, elems: &[String]) {
  let joined = elems.join("/");
  assert_eq!(f.ask_node(looker, SelectString(joined.clone())), Some(result.clone()));
  assert_eq!(f.ask_node(looker, SelectString(format!("{joined}/"))), Some(result.clone()));
}

fn up(levels: usize) -> Vec<String> {
  vec!["..".to_string(); levels]
}

// "select actors by their relative path"
#[test]
fn an_actor_context_selects_actors_by_their_relative_path() {
  let mut f = Fixture::new();
  let (user, root) = (f.user(), f.root());
  let (c1, c2, c21) = (f.c1.clone(), f.c2.clone(), f.c21.clone());
  check_relative(&mut f, &c1, &user, &up(1));
  for looker in [&c1, &c2] {
    for target in f.all() {
      let mut elems = up(1);
      elems.extend(elements(&target).into_iter().skip(1));
      check_relative(&mut f, looker, &target, &elems);
    }
  }
  check_relative(&mut f, &c21, &user, &up(2));
  check_relative(&mut f, &c21, &root, &up(3));
  check_relative(&mut f, &c21, &root, &up(4));
  f.spec.terminate();
}

// "find system-generated actors"
#[test]
fn an_actor_context_finds_system_generated_actors() {
  let mut f = Fixture::new();
  let root = f.root();
  for target in [root.clone(), f.syst(), f.user()] {
    for looker in f.all() {
      assert_eq!(f.ask_node(&looker, SelectPath(target.path())), Some(target.clone()));
      assert_eq!(f.ask_node(&looker, SelectString(target.path().to_string())), Some(target.clone()));
      assert_eq!(f.ask_node(&looker, SelectString(format!("{}/", target.path()))), Some(target.clone()));
    }
    if target != root {
      let c1 = f.c1.clone();
      let path = format!("../../{}/", elements(&target).join("/"));
      assert_eq!(f.ask_node(&c1, SelectString(path)), Some(target.clone()));
    }
  }
  f.spec.terminate();
}

// "return deadLetters or ActorIdentity(None), respectively, for non-existing paths"
#[test]
fn an_actor_context_returns_dead_letters_or_actor_identity_none_for_non_existing_paths() {
  let mut f = Fixture::new();
  for looker in f.all() {
    assert_eq!(f.ask_node(&looker, SelectString("a/b/c".to_string())), None);
    assert_eq!(f.ask_node(&looker, SelectString("pekko://all-systems/Nobody".to_string())), None);
    assert_eq!(f.ask_node(&looker, SelectPath(f.user_path().with_child("hallo"))), None);
    // Original: `looker.path.child("hallo")` and
    // `looker.path.descendant(Seq("a", "b").asJava)`.
    assert_eq!(f.ask_node(&looker, SelectPath(looker.path().with_child("hallo"))), None);
    assert_eq!(f.ask_node(&looker, SelectPath(looker.path().with_child("a").with_child("b"))), None);
  }
  f.spec.terminate();
}

// --- "An ActorSelection must" ---

fn hash_of<T: Hash>(value: &T) -> u64 {
  let mut hasher = DefaultHasher::new();
  value.hash(&mut hasher);
  hasher.finish()
}

// "send messages directly"
#[test]
fn an_actor_selection_sends_messages_directly() {
  let mut f = Fixture::new();
  let dead_letters = f.spec.system().dead_letters();
  ActorSelection::from_path(f.c1.clone(), "").tell(GetSender(f.spec.test_actor()), dead_letters.clone());
  assert_eq!(f.spec.expect_msg_type::<ActorRef>(), dead_letters);
  let last_sender = f.spec.test_kit_mut().last_message().expect("a message arrived").sender().clone();
  assert_eq!(last_sender, f.c1);
  f.spec.terminate();
}

// "send messages to string path"
#[test]
fn an_actor_selection_sends_messages_to_string_path() {
  let mut f = Fixture::new();
  // The original sends without an implicit sender, so the sender is
  // `deadLetters`.
  let dead_letters = f.spec.system().dead_letters();
  f.spec
    .system()
    .actor_selection_from_string("/user/c2/c21")
    .tell(GetSender(f.spec.test_actor()), dead_letters.clone());
  assert_eq!(f.spec.expect_msg_type::<ActorRef>(), dead_letters);
  let last_sender = f.spec.test_kit_mut().last_message().expect("a message arrived").sender().clone();
  assert_eq!(last_sender, f.c21);
  f.spec.terminate();
}

// "send messages to actor path"
#[test]
fn an_actor_selection_sends_messages_to_actor_path() {
  let mut f = Fixture::new();
  let path = f.user_path().with_child("c2").with_child("c21");
  // The original sends without an implicit sender, so the sender is
  // `deadLetters`.
  let dead_letters = f.spec.system().dead_letters();
  f.selection(&path).tell(GetSender(f.spec.test_actor()), dead_letters.clone());
  assert_eq!(f.spec.expect_msg_type::<ActorRef>(), dead_letters);
  let last_sender = f.spec.test_kit_mut().last_message().expect("a message arrived").sender().clone();
  assert_eq!(last_sender, f.c21);
  f.spec.terminate();
}

// "send messages with correct sender"
#[test]
fn an_actor_selection_sends_messages_with_correct_sender() {
  let mut f = Fixture::new();
  let test_actor = f.spec.test_actor();
  let (c1, c2, c21) = (f.c1.clone(), f.c2.clone(), f.c21.clone());
  ActorSelection::from_path(c21, "../../*").tell(GetSender(test_actor), c1.clone());

  let mut actors = Vec::new();
  for _ in 0..2 {
    let seen_sender = f.spec.expect_msg_type::<ActorRef>();
    assert_eq!(seen_sender, c1);
    let last_sender = f.spec.test_kit_mut().last_message().expect("a message arrived").sender().clone();
    actors.push(last_sender);
  }
  assert_eq!(actors.len(), 2);
  assert!(actors.contains(&c1));
  assert!(actors.contains(&c2));
  assert_ne!(actors[0], actors[1]);
  let no_message_window = f.dilated(Duration::from_millis(200));
  f.spec.test_kit_mut().expect_no_message(no_message_window);
  f.spec.terminate();
}

// "drop messages which cannot be delivered"
#[test]
fn an_actor_selection_drops_messages_which_cannot_be_delivered() {
  let mut f = Fixture::new();
  let test_actor = f.spec.test_actor();
  let (c2, c21) = (f.c2.clone(), f.c21.clone());
  ActorSelection::from_path(c21.clone(), "../../*/c21").tell(GetSender(test_actor), c2.clone());

  let seen_sender = f.spec.expect_msg_type::<ActorRef>();
  assert_eq!(seen_sender, c2);
  let last_sender = f.spec.test_kit_mut().last_message().expect("a message arrived").sender().clone();
  assert_eq!(last_sender, c21);
  let no_message_window = f.dilated(Duration::from_millis(200));
  f.spec.test_kit_mut().expect_no_message(no_message_window);
  f.spec.terminate();
}

// "resolve one actor with explicit timeout"
#[test]
fn an_actor_selection_resolves_one_actor_with_explicit_timeout() {
  let mut f = Fixture::new();
  let s = f.selection(&f.user_path().with_child("c2"));
  let resolved = s.resolve_one(Timeout::new(f.dilated(Duration::from_secs(1)))).try_await_result(f.timeout());
  assert_eq!(resolved.ok(), Some(f.c2.clone()));
  f.spec.terminate();
}

// "resolve one actor with implicit timeout"
#[test]
fn an_actor_selection_resolves_one_actor_with_implicit_timeout() {
  let mut f = Fixture::new();
  let s = f.selection(&f.user_path().with_child("c2"));
  // The original's implicit timeout comes from `DefaultTimeout`.
  let resolved = s.resolve_one(f.spec.test_kit_settings().default_timeout()).try_await_result(f.timeout());
  assert_eq!(resolved.ok(), Some(f.c2.clone()));
  f.spec.terminate();
}

// "resolve non-existing with Failure"
#[test]
fn an_actor_selection_resolves_non_existing_with_failure() {
  let mut f = Fixture::new();
  let s = f.selection(&f.user_path().with_child("none"));
  let resolved = s.resolve_one(Timeout::new(f.dilated(Duration::from_secs(1)))).try_await_result(f.timeout());
  assert!(
    resolved.expect_err("resolving a missing actor fails").not_found().is_some(),
    "resolving a missing actor fails with ActorNotFound"
  );
  f.spec.terminate();
}

// "compare equally"
#[test]
fn an_actor_selection_compares_equally() {
  let mut f = Fixture::new();
  let (c2, c21) = (f.c2.clone(), f.c21.clone());
  assert_eq!(
    ActorSelection::from_path(c21.clone(), "../*/hello"),
    ActorSelection::from_path(c21.clone(), "../*/hello")
  );
  assert_eq!(
    hash_of(&ActorSelection::from_path(c21.clone(), "../*/hello")),
    hash_of(&ActorSelection::from_path(c21.clone(), "../*/hello")),
  );
  assert_ne!(ActorSelection::from_path(c2.clone(), "../*/hello"), ActorSelection::from_path(c21.clone(), "../*/hello"));
  assert_ne!(
    hash_of(&ActorSelection::from_path(c2, "../*/hello")),
    hash_of(&ActorSelection::from_path(c21.clone(), "../*/hello")),
  );
  assert_ne!(ActorSelection::from_path(c21.clone(), "../*/hell"), ActorSelection::from_path(c21.clone(), "../*/hello"));
  assert_ne!(
    hash_of(&ActorSelection::from_path(c21.clone(), "../*/hell")),
    hash_of(&ActorSelection::from_path(c21, "../*/hello")),
  );
  f.spec.terminate();
}

// "print nicely"
#[test]
fn an_actor_selection_prints_nicely() {
  let mut f = Fixture::new();
  let c21 = f.c21.clone();
  let expected =
    format!("ActorSelection[Anchor(pekko://{SPEC_SYSTEM_NAME}/user/c2/c21#{}), Path(/../*/hello)]", c21.uid());
  assert_eq!(ActorSelection::from_path(c21, "../*/hello").to_string(), expected);
  f.spec.terminate();
}

// "have a stringly serializable path"
#[test]
fn an_actor_selection_has_a_stringly_serializable_path() {
  let mut f = Fixture::new();
  let user = f.user_path();
  assert_eq!(
    f.selection(&user.with_child("c2")).to_serialization_format(),
    format!("pekko://{SPEC_SYSTEM_NAME}/user/c2"),
  );
  assert_eq!(
    f.selection(&user.with_child("c2").with_child("c21")).to_serialization_format(),
    format!("pekko://{SPEC_SYSTEM_NAME}/user/c2/c21"),
  );
  assert_eq!(
    ActorSelection::from_path(f.c2.clone(), "/").to_serialization_format(),
    format!("pekko://{SPEC_SYSTEM_NAME}/user/c2"),
  );
  assert_eq!(
    ActorSelection::from_path(f.c2.clone(), "../*/hello").to_serialization_format(),
    format!("pekko://{SPEC_SYSTEM_NAME}/user/c2/../*/hello"),
  );
  assert_eq!(
    ActorSelection::from_path(f.c2.clone(), "/../*/hello").to_serialization_format(),
    format!("pekko://{SPEC_SYSTEM_NAME}/user/c2/../*/hello"),
  );
  f.spec.terminate();
}

// "send ActorSelection targeted to missing actor to deadLetters"
#[test]
fn an_actor_selection_sends_selection_targeted_to_missing_actor_to_dead_letters() {
  let mut f = Fixture::new();
  let mut p = TestProbe::new(f.spec.system_mut());
  f.spec.system().event_stream().subscribe(Some(p.ref_handle()), EventClass::of::<DeadLetter>());
  let test_actor = f.spec.test_actor();
  f.spec.system().actor_selection_from_string("/user/missing").tell("boom", test_actor.clone());
  let d = p.expect_msg_type::<DeadLetter>();
  assert_eq!(d.message().downcast_ref::<&'static str>(), Some(&"boom"));
  assert_eq!(d.sender(), &test_actor);
  assert_eq!(d.recipient().path().to_string_without_address(), "/user/missing");
  f.spec.terminate();
}

// "deliver a wildcard selection promptly even when the pattern would make a regex backtrack"
#[test]
fn an_actor_selection_delivers_a_wildcard_selection_promptly_even_when_the_pattern_would_make_a_regex_backtrack() {
  let mut f = Fixture::new();
  let top = f.spec.system_mut().actor_of_named(node_props(), "backtrack").expect("the name is free");
  // A 36 character child name, the length at which the old regex matching took
  // tens of seconds for a 26 character pattern.
  let child_name = "a".repeat(36);
  ask_create(&f.spec, &top, &child_name);

  let mut probe = TestProbe::new(f.spec.system_mut());
  // It cannot match: the name has no 'b'.
  let pattern = format!("{}*b", "*a".repeat(12));
  let started = Instant::now();
  f.spec
    .system()
    .actor_selection_from_string(&format!("/user/backtrack/{pattern}"))
    .tell(Identify::new(4_i32), probe.ref_handle());
  let identity = probe.expect_msg_type::<ActorIdentity>();
  assert_eq!(identity.correlation_id().downcast_ref::<i32>(), Some(&4));
  assert_eq!(identity.actor_ref(), None);
  assert!(started.elapsed() < f.dilated(Duration::from_secs(3)), "took {:?}", started.elapsed());
  f.spec.terminate();
}

fn expect_identity(probe: &mut TestProbe, id: i32) -> Option<ActorRef> {
  let identity = probe.expect_msg_type::<ActorIdentity>();
  assert_eq!(identity.correlation_id().downcast_ref::<i32>(), Some(&id));
  identity.actor_ref().cloned()
}

// "identify actors with wildcard selection correctly"
#[test]
fn an_actor_selection_identifies_actors_with_wildcard_selection_correctly() {
  let mut f = Fixture::new();
  let top = f.spec.system_mut().actor_of_named(node_props(), "a").expect("the name is free");
  let b1 = ask_create(&f.spec, &top, "b1");
  let b2 = ask_create(&f.spec, &top, "b2");
  let c = ask_create(&f.spec, &b2, "c");
  let d = ask_create(&f.spec, &c, "d");

  let no_message = f.spec.test_kit_settings().expect_no_message_default_timeout();
  let mut probe = TestProbe::new(f.spec.system_mut());
  let select = |path: &str, id: i32, probe: &TestProbe, f: &Fixture| {
    f.spec.system().actor_selection_from_string(path).tell(Identify::new(id), probe.ref_handle());
  };

  select("/user/a/*", 1, &probe, &f);
  let first_two: Vec<Option<ActorRef>> = (0..2).map(|_| expect_identity(&mut probe, 1)).collect();
  let expected = [Some(b1.clone()), Some(b2.clone())];
  assert!(
    first_two.len() == expected.len() && expected.iter().all(|identity| first_two.contains(identity)),
    "expected {expected:?} in any order, got {first_two:?}"
  );
  probe.expect_no_message(no_message);

  select("/user/a/b1/*", 2, &probe, &f);
  assert_eq!(expect_identity(&mut probe, 2), None);

  select("/user/a/*/c", 3, &probe, &f);
  assert_eq!(expect_identity(&mut probe, 3), Some(c.clone()));
  probe.expect_no_message(no_message);

  select("/user/a/b2/*/d", 4, &probe, &f);
  assert_eq!(expect_identity(&mut probe, 4), Some(d.clone()));
  probe.expect_no_message(no_message);

  select("/user/a/*/*/d", 5, &probe, &f);
  assert_eq!(expect_identity(&mut probe, 5), Some(d.clone()));
  probe.expect_no_message(no_message);

  select("/user/a/*/c/*", 6, &probe, &f);
  assert_eq!(expect_identity(&mut probe, 6), Some(d));
  probe.expect_no_message(no_message);

  select("/user/a/b2/*/d/e", 7, &probe, &f);
  assert_eq!(expect_identity(&mut probe, 7), None);
  probe.expect_no_message(no_message);

  select("/user/a/*/c/d/e", 8, &probe, &f);
  probe.expect_no_message(no_message);
  f.spec.terminate();
}

// "forward to selection"
#[test]
fn an_actor_selection_forwards_to_selection() {
  let mut f = Fixture::new();
  f.c2.tell(Forward("c21".to_string(), "hello"), f.spec.test_actor());
  assert_eq!(f.spec.expect_msg_type::<&'static str>(), "hello");
  let last_sender = f.spec.test_kit_mut().last_message().expect("a message arrived").sender().clone();
  assert_eq!(last_sender, f.c21);
  f.spec.terminate();
}
