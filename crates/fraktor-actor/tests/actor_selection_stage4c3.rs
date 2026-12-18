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

// Behaviour-level regression tests for stage 4c-3 (shared wildcard
// ActorSelection resolution via ActorTree, #255).

use std::sync::{Arc, Mutex};
use std::thread;

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::DeadLetter, Actor, ActorContext, ActorIdentity, FunctionRef, Identify, PoisonPill, Props,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Clone, Debug, PartialEq, Eq)]
struct SpawnChild(&'static str);

#[derive(Clone, Debug, PartialEq, Eq)]
struct SpawnFunctionRef {
  reply_to: ActorRef,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Ping(u32);

struct TreeNode {
  log: Arc<Mutex<Vec<(String, u32)>>>,
  identify_log: Arc<Mutex<Vec<(String, u64)>>>,
}

impl TreeNode {
  fn new(log: Arc<Mutex<Vec<(String, u32)>>>, identify_log: Arc<Mutex<Vec<(String, u64)>>>) -> Self {
    Self { log, identify_log }
  }
}

impl Actor for TreeNode {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(spawn) = message.downcast_ref::<SpawnChild>() {
      let log = self.log.clone();
      let identify_log = self.identify_log.clone();
      let child = context
        .actor_of(Props::new(move || TreeNode::new(log.clone(), identify_log.clone())), spawn.0)
        .expect("child name is free");
      let sender = context.sender();
      context.tell(&sender, child);
      return Ok(());
    }
    if let Some(req) = message.downcast_ref::<SpawnFunctionRef>() {
      let log = self.log.clone();
      let reply_to = req.reply_to.clone();
      let fref = context.add_function_ref(move |_: Option<&ActorRef>, msg: Message| {
        if let Some(ping) = msg.downcast_ref::<Ping>() {
          log.lock().expect("log lock").push((String::from("function_ref"), ping.0));
        }
      });
      context.tell(&reply_to, fref);
      return Ok(());
    }
    if let Some(ping) = message.downcast_ref::<Ping>() {
      let name = context.self_ref().path().name().to_string();
      self.log.lock().expect("log lock").push((name, ping.0));
      return Ok(());
    }
    if let Some(identify) = message.downcast_ref::<Identify>() {
      if let Some(id) = identify.message_id().downcast_ref::<u64>() {
        let name = context.self_ref().path().name().to_string();
        self.identify_log.lock().expect("identify log lock").push((name, *id));
      }
    };
    Ok(())
  }
}

fn spawn_root_node(
  spec: &mut FraktorSpec,
  name: &str,
  log: Arc<Mutex<Vec<(String, u32)>>>,
  identify_log: Arc<Mutex<Vec<(String, u64)>>>,
) -> ActorRef {
  spec
    .system_mut()
    .actor_of_named(Props::new(move || TreeNode::new(log.clone(), identify_log.clone())), name)
    .expect("top-level name is free")
}

fn spawn_child(spec: &mut FraktorSpec, parent: &ActorRef, name: &'static str) -> ActorRef {
  let sender = spec.test_actor();
  parent.tell(SpawnChild(name), sender);
  spec.system_mut().run_until_idle();
  spec.expect_msg_type::<ActorRef>()
}

fn collect_dead_letters(spec: &mut FraktorSpec) -> Arc<Mutex<Vec<String>>> {
  let dead = Arc::new(Mutex::new(Vec::<String>::new()));
  let sink = dead.clone();
  let collector =
    spec.system_mut().function_ref("dead-letter-collector", move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        sink.lock().expect("dead letter lock").push(letter.recipient().path().to_string_without_address());
      }
    });
  spec.system().event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>());
  dead
}

mod stage4c3_tests {
  use super::*;

  #[test]
  fn wildcard_star_reaches_every_matching_child() {
    let mut spec = FraktorSpec::new("Stage4c3WildcardStar");
    let log = Arc::new(Mutex::new(Vec::new()));
    let identify_log = Arc::new(Mutex::new(Vec::new()));
    let parent = spawn_root_node(&mut spec, "parent", log.clone(), identify_log);
    let _a = spawn_child(&mut spec, &parent, "worker-a");
    let _b = spawn_child(&mut spec, &parent, "worker-b");
    let _other = spawn_child(&mut spec, &parent, "other");

    let all_path = parent.path().with_child("*");
    spec.system().actor_selection(&all_path).tell(Ping(1), spec.system().dead_letters());
    spec.system_mut().run_until_idle();

    let mut received: Vec<String> = log.lock().expect("log lock").drain(..).map(|(name, _)| name).collect();
    received.sort();
    assert_eq!(received, vec!["other", "worker-a", "worker-b"]);

    let prefix_path = parent.path().with_child("worker-*");
    spec.system().actor_selection(&prefix_path).tell(Ping(2), spec.system().dead_letters());
    spec.system_mut().run_until_idle();

    let mut prefixed: Vec<String> = log.lock().expect("log lock").drain(..).map(|(name, _)| name).collect();
    prefixed.sort();
    assert_eq!(prefixed, vec!["worker-a", "worker-b"]);

    spec.terminate();
  }

  #[test]
  fn wildcard_question_mark_matches_single_character() {
    let mut spec = FraktorSpec::new("Stage4c3WildcardQuestion");
    let log = Arc::new(Mutex::new(Vec::new()));
    let identify_log = Arc::new(Mutex::new(Vec::new()));
    let parent = spawn_root_node(&mut spec, "parent", log.clone(), identify_log);
    let _w1 = spawn_child(&mut spec, &parent, "worker-1");
    let _w2 = spawn_child(&mut spec, &parent, "worker-2");
    let _w10 = spawn_child(&mut spec, &parent, "worker-10");

    let q_path = parent.path().with_child("worker-?");
    spec.system().actor_selection(&q_path).tell(Ping(7), spec.system().dead_letters());
    spec.system_mut().run_until_idle();

    let mut received: Vec<String> = log.lock().expect("log lock").drain(..).map(|(name, _)| name).collect();
    received.sort();
    assert_eq!(received, vec!["worker-1", "worker-2"]);

    spec.terminate();
  }

  #[test]
  fn wildcard_fan_out_does_not_dead_letter_empty_branches() {
    let mut spec = FraktorSpec::new("Stage4c3WildcardFanOut");
    let dead = collect_dead_letters(&mut spec);
    let log = Arc::new(Mutex::new(Vec::new()));
    let identify_log = Arc::new(Mutex::new(Vec::new()));
    let parent = spawn_root_node(&mut spec, "parent", log.clone(), identify_log);
    let _a = spawn_child(&mut spec, &parent, "branch-a");
    let _b = spawn_child(&mut spec, &parent, "branch-b");

    let missing_after_fanout = parent.path().with_child("*").with_child("nobody");
    spec.system().actor_selection(&missing_after_fanout).tell(Ping(9), spec.system().dead_letters());
    spec.system_mut().run_until_idle();

    assert!(log.lock().expect("log lock").is_empty());
    assert_eq!(dead.lock().expect("dead letter lock").as_slice(), &[] as &[String]);

    spec.terminate();
  }

  #[test]
  fn wildcard_single_match_without_fan_out_dead_letters_missing_child() {
    let mut spec = FraktorSpec::new("Stage4c3WildcardSingleMatch");
    let dead = collect_dead_letters(&mut spec);
    let log = Arc::new(Mutex::new(Vec::new()));
    let identify_log = Arc::new(Mutex::new(Vec::new()));
    let parent = spawn_root_node(&mut spec, "parent", log, identify_log);
    let _only = spawn_child(&mut spec, &parent, "only");

    let missing = parent.path().with_child("*").with_child("nobody");
    spec.system().actor_selection(&missing).tell(Ping(10), spec.system().dead_letters());
    spec.system_mut().run_until_idle();

    assert_eq!(dead.lock().expect("dead letter lock").as_slice(), &[String::from("/user/parent/only/nobody")]);

    spec.terminate();
  }

  #[test]
  fn wildcard_zero_matches_at_leaf_dead_letters_once() {
    let mut spec = FraktorSpec::new("Stage4c3WildcardZeroLeaf");
    let dead = collect_dead_letters(&mut spec);
    let log = Arc::new(Mutex::new(Vec::new()));
    let identify_log = Arc::new(Mutex::new(Vec::new()));
    let parent = spawn_root_node(&mut spec, "parent", log, identify_log);
    let _a = spawn_child(&mut spec, &parent, "alpha");

    let unmatched = parent.path().with_child("beta-*");
    spec.system().actor_selection(&unmatched).tell(Ping(11), spec.system().dead_letters());
    spec.system_mut().run_until_idle();

    assert_eq!(dead.lock().expect("dead letter lock").as_slice(), &[String::from("/user/parent/beta-*")]);

    spec.terminate();
  }

  #[test]
  fn selection_parent_element_reaches_parent_and_sibling() {
    let mut spec = FraktorSpec::new("Stage4c3SelectParent");
    let dead = collect_dead_letters(&mut spec);
    let log = Arc::new(Mutex::new(Vec::new()));
    let identify_log = Arc::new(Mutex::new(Vec::new()));
    let parent = spawn_root_node(&mut spec, "parent", log.clone(), identify_log);
    let child = spawn_child(&mut spec, &parent, "child");
    let _sibling = spawn_child(&mut spec, &parent, "sibling");

    let to_parent = child.path().with_child("..");
    spec.system().actor_selection(&to_parent).tell(Ping(21), spec.system().dead_letters());
    spec.system_mut().run_until_idle();
    assert_eq!(log.lock().expect("log lock").drain(..).collect::<Vec<_>>(), vec![(String::from("parent"), 21)]);

    let to_sibling = child.path().with_child("..").with_child("sibling");
    spec.system().actor_selection(&to_sibling).tell(Ping(22), spec.system().dead_letters());
    spec.system_mut().run_until_idle();
    assert_eq!(log.lock().expect("log lock").drain(..).collect::<Vec<_>>(), vec![(String::from("sibling"), 22)]);

    let through_missing = parent.path().with_child("missing").with_child("..");
    spec.system().actor_selection(&through_missing).tell(Ping(23), spec.system().dead_letters());
    spec.system_mut().run_until_idle();
    assert!(log.lock().expect("log lock").is_empty());
    assert_eq!(dead.lock().expect("dead letter lock").as_slice(), &[String::from("/user/parent/missing/..")]);

    spec.terminate();
  }

  #[test]
  fn selection_name_finds_function_ref_but_pattern_does_not() {
    let mut spec = FraktorSpec::new("Stage4c3FunctionRefSelection");
    let log = Arc::new(Mutex::new(Vec::new()));
    let identify_log = Arc::new(Mutex::new(Vec::new()));
    let parent = spawn_root_node(&mut spec, "parent", log.clone(), identify_log);
    let _cell_child = spawn_child(&mut spec, &parent, "cell-child");

    let probe = spec.test_actor();
    parent.tell(SpawnFunctionRef { reply_to: probe }, spec.system().dead_letters());
    spec.system_mut().run_until_idle();
    let fref = spec.expect_msg_type::<FunctionRef>();

    // Exact name reaches the function ref.
    spec.system().actor_selection(&fref.path()).tell(Ping(31), spec.system().dead_letters());
    spec.system_mut().run_until_idle();
    assert_eq!(log.lock().expect("log lock").drain(..).collect::<Vec<_>>(), vec![(String::from("function_ref"), 31)]);

    // Wildcard pattern matches only cell children, never function refs.
    let star_path = parent.path().with_child("*");
    spec.system().actor_selection(&star_path).tell(Ping(32), spec.system().dead_letters());
    spec.system_mut().run_until_idle();
    assert_eq!(log.lock().expect("log lock").drain(..).collect::<Vec<_>>(), vec![(String::from("cell-child"), 32)]);

    spec.terminate();
  }

  #[test]
  fn selection_with_identify_reaches_matching_children() {
    let mut spec = FraktorSpec::new("Stage4c3IdentifyWildcard");
    let log = Arc::new(Mutex::new(Vec::new()));
    let identify_log = Arc::new(Mutex::new(Vec::new()));
    let parent = spawn_root_node(&mut spec, "parent", log, identify_log.clone());
    let c1 = spawn_child(&mut spec, &parent, "c1");
    let c2 = spawn_child(&mut spec, &parent, "c2");

    let star_path = parent.path().with_child("*");
    let sender = spec.test_actor();
    spec.system().actor_selection(&star_path).tell(Identify::new(42_u64), sender);
    spec.system_mut().run_until_idle();

    let first = spec.expect_msg_type::<ActorIdentity>();
    let second = spec.expect_msg_type::<ActorIdentity>();
    let mut observed: Vec<(Option<ActorRef>, u64)> = [first, second]
      .into_iter()
      .map(|identity| {
        let id = *identity.correlation_id().downcast_ref::<u64>().expect("correlation id is u64");
        (identity.actor_ref().cloned(), id)
      })
      .collect();
    observed.sort_by_key(|(actor_ref, _)| actor_ref.as_ref().map(|r| r.path().name().to_string()));
    assert_eq!(observed, vec![(Some(c1), 42), (Some(c2), 42)]);
    assert!(identify_log.lock().expect("identify log lock").is_empty());

    spec.terminate();
  }

  #[test]
  fn wildcard_selection_is_not_overtaken_by_a_later_direct_send() {
    let mut spec = FraktorSpec::new("Stage4c3WildcardOrdering");
    let dead = collect_dead_letters(&mut spec);
    let log = Arc::new(Mutex::new(Vec::new()));
    let identify_log = Arc::new(Mutex::new(Vec::new()));
    let parent = spawn_root_node(&mut spec, "parent", log.clone(), identify_log);
    let c1 = spawn_child(&mut spec, &parent, "c1");
    let c2 = spawn_child(&mut spec, &parent, "c2");

    let sender = spec.system().dead_letters();
    let star_path = parent.path().with_child("*");
    spec.system().actor_selection(&star_path).tell(Ping(55), sender.clone());
    c1.tell(PoisonPill, sender.clone());
    c2.tell(PoisonPill, sender);
    spec.system_mut().run_until_idle();

    let mut received: Vec<(String, u32)> = log.lock().expect("log lock").drain(..).collect();
    received.sort();
    assert_eq!(received, vec![(String::from("c1"), 55), (String::from("c2"), 55)]);
    assert_eq!(dead.lock().expect("dead letter lock").as_slice(), &[] as &[String]);

    spec.terminate();
  }

  #[test]
  fn concurrent_wildcard_selections_resolve_thread_safely_from_shared_tree() {
    let mut spec = FraktorSpec::new("Stage4c3ConcurrentSelection");
    let log = Arc::new(Mutex::new(Vec::new()));
    let identify_log = Arc::new(Mutex::new(Vec::new()));
    let parent = spawn_root_node(&mut spec, "parent", log.clone(), identify_log);
    let _c1 = spawn_child(&mut spec, &parent, "c1");
    let _c2 = spawn_child(&mut spec, &parent, "c2");

    let star_path: ActorPath = parent.path().with_child("*");
    let threads: Vec<_> = (0..4_u32)
      .map(|tid| {
        let selection = spec.system().actor_selection(&star_path);
        let dead_letters = spec.system().dead_letters();
        thread::spawn(move || {
          for i in 0..10_u32 {
            selection.tell(Ping(tid * 100 + i), dead_letters.clone());
          }
        })
      })
      .collect();

    for handle in threads {
      handle.join().expect("sender thread completes");
    }
    spec.system_mut().run_until_idle();

    let entries = log.lock().expect("log lock");
    let c1_count = entries.iter().filter(|(name, _)| name == "c1").count();
    let c2_count = entries.iter().filter(|(name, _)| name == "c2").count();
    assert_eq!(c1_count, 40);
    assert_eq!(c2_count, 40);
    drop(entries);

    spec.terminate();
  }
}
