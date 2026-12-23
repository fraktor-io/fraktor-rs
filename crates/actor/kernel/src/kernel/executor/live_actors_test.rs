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

//! Unit tests for [`ActorTree`](super::ActorTree): the handles registered at
//! their paths, and the `/temp` table, which only an ask (`blocking-api`)
//! registers into.

use alloc::boxed::Box;
#[cfg(feature = "blocking-api")]
use alloc::format;
#[cfg(feature = "blocking-api")]
use alloc::string::String;
use alloc::vec::Vec;
use core::slice;
use std::sync::Mutex;

use super::ActorTree;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::{next_actor_ref, ActorRef, UidSelector};
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, SpinLockFactory};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::sync::{LockFactory, RawLock};

impl ActorTree {
  /// Returns whether the tree keeps a node for any path.
  fn holds_no_path(&self) -> bool {
    self.state.with(|state| state.roots.is_empty())
  }

  /// How many temporary actors the table under `/temp` holds, reachable or
  /// not.
  #[cfg(feature = "blocking-api")]
  fn temp_actor_count(&self) -> usize {
    self.state.with(|state| state.temp_children.len())
  }
}

fn handle_at(path: ActorPath) -> ActorRef {
  next_actor_ref(path, Arc::new(FunctionBoundary::new(Arc::new(|_: &ActorRef, _: Message| {}))))
}

/// A tree with a root and a user guardian, and the handles of both.
struct System {
  tree: ActorTree,
  root: ActorRef,
  user: ActorRef,
}

impl System {
  fn new() -> Self {
    let root = handle_at(ActorPath::from_root(RootActorPath::new(Address::new("pekko", "LiveActors"))));
    let user = handle_at(root.path().with_child("user"));
    let tree = ActorTree::new(&SpinLockFactory);
    tree.insert_cell(root.clone());
    tree.insert_cell(user.clone());
    Self { tree, root, user }
  }

  /// Registers a cell named `name` below `parent` without asking whether the
  /// name is taken.
  fn cell(&self, parent: &ActorRef, name: &str) -> ActorRef {
    let actor = handle_at(parent.path().with_child(name));
    self.tree.insert_cell(actor.clone());
    actor
  }

  fn function_ref(&self, parent: &ActorRef, name: &str) -> ActorRef {
    let actor = handle_at(parent.path().with_child(name));
    self.tree.insert_function_ref(actor.clone());
    actor
  }

  fn children(&self, parent: &ActorRef) -> Vec<ActorRef> {
    self.tree.children_of(&parent.path())
  }

  fn single_child(&self, parent: &ActorRef, name: &str) -> Option<ActorRef> {
    self.tree.get_single_child(parent, name, UidSelector::ANY)
  }
}

#[test]
fn children_are_listed_by_name_in_any_order_of_registration() {
  let system = System::new();
  let b = system.cell(&system.user, "b");
  let function = system.function_ref(&system.user, "ab");
  let c = system.cell(&system.user, "c");
  let a = system.cell(&system.user, "a");

  assert_eq!(system.children(&system.user), [a.clone(), b.clone(), c.clone()]);
  assert_eq!(system.tree.current_children_of(&system.user), [a, b, c]);
  assert_eq!(system.tree.child_of(&system.user.path(), "ab"), None, "a function reference is no cell child");
  assert_eq!(system.single_child(&system.user, "ab"), Some(function));
}

#[test]
fn cells_that_share_a_name_are_found_and_listed_oldest_first() {
  let system = System::new();
  let [first, second, third] = ["twin"; 3].map(|name| system.cell(&system.user, name));
  let after = system.cell(&system.user, "zz");
  assert_eq!(system.children(&system.user), [first.clone(), second.clone(), third.clone(), after.clone()]);
  assert_eq!(system.tree.child_of(&system.user.path(), "twin"), Some(first.clone()));

  system.tree.remove_cell(&second);
  assert_eq!(system.children(&system.user), [first.clone(), third.clone(), after.clone()]);

  system.tree.remove_cell(&first);
  assert_eq!(system.tree.child_of(&system.user.path(), "twin"), Some(third.clone()));
  assert!(system.tree.has_child_name(&system.user.path(), "twin"));

  system.tree.remove_cell(&third);
  assert!(!system.tree.has_child_name(&system.user.path(), "twin"));
  assert_eq!(system.children(&system.user), [after]);
}

#[test]
fn a_name_is_taken_until_its_cell_is_taken_out() {
  let system = System::new();
  let first = system.cell(&system.user, "a");
  let second = handle_at(first.path());

  assert_eq!(system.tree.try_insert_cell(second.clone()), Err(second.clone()));
  assert_eq!(system.children(&system.user), slice::from_ref(&first), "a refused cell leaves no trace");

  system.tree.remove_cell(&first);
  assert_eq!(system.tree.try_insert_cell(second.clone()), Ok(()));
  system.tree.remove_cell(&first);
  assert_eq!(system.children(&system.user), [second], "a cell that is gone takes no other one out");
}

/// What another thread does once the lock has been taken a number of times.
type Rival = Arc<Mutex<Option<(usize, Box<dyn FnOnce() + Send>)>>>;

/// Makes locks that let the rival run while nobody holds them.
struct RivalLocks(Rival);

impl LockFactory for RivalLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(RivalLock { lock: SpinLockFactory.new_lock(), rival: Arc::clone(&self.0) })
  }
}

struct RivalLock {
  lock: Box<dyn RawLock>,
  rival: Rival,
}

impl RivalLock {
  /// Runs the rival when its time has come, before the next section.
  fn let_the_rival_in(&self) {
    let mut rival = self.rival.lock().unwrap();
    let due = match rival.as_mut() {
      | Some((0, _)) => rival.take(),
      | Some((sections, _)) => {
        *sections -= 1;
        None
      },
      | None => None,
    };
    drop(rival);
    if let Some((_, step)) = due {
      step();
    }
  }
}

// SAFETY: `lock` keeps the contract; the rival runs before the section, while
// this call does not hold the lock.
unsafe impl RawLock for RivalLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.let_the_rival_in();
    self.lock.lock(section);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.let_the_rival_in();
    self.lock.try_lock(section)
  }
}

#[test]
fn a_name_goes_to_one_cell_wherever_another_creation_comes_in_between() {
  for sections in 0..4 {
    let rival = Rival::default();
    let tree = Arc::new(ActorTree::new(&RivalLocks(Arc::clone(&rival))));
    let parent = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "LiveActors"))).with_child("user");
    let [mine, theirs] = [(); 2].map(|()| handle_at(parent.with_child("contested")));
    let their_result = Arc::new(Mutex::new(None));
    let step = {
      let (tree, theirs, result) = (Arc::clone(&tree), theirs.clone(), Arc::clone(&their_result));
      move || *result.lock().unwrap() = Some(tree.try_insert_cell(theirs))
    };
    *rival.lock().unwrap() = Some((sections, Box::new(step)));

    let my_result = tree.try_insert_cell(mine.clone());
    while rival.lock().unwrap().is_some() {
      tree.has_cell_children(&parent);
    }

    let their_result = their_result.lock().unwrap().take().expect("the rival ran");
    let (winner, loser) = if my_result.is_ok() { (mine, their_result) } else { (theirs, my_result) };
    assert!(loser.is_err(), "both creations got the name after {sections} sections");
    assert_eq!(tree.children_of(&parent), [winner], "the name went to one cell after {sections} sections");
  }
}

#[test]
fn a_function_reference_leaves_its_name_free_for_a_cell_which_is_found_first() {
  let system = System::new();
  let function = system.function_ref(&system.user, "a");
  assert!(!system.tree.has_child_name(&system.user.path(), "a"));
  let cell = handle_at(function.path());
  assert_eq!(system.tree.try_insert_cell(cell.clone()), Ok(()));
  assert_eq!(system.single_child(&system.user, "a"), Some(cell.clone()));

  system.tree.remove_cell(&function);
  system.tree.remove_function_ref(&cell);
  assert_eq!(system.children(&system.user), slice::from_ref(&cell), "each kind is taken out as itself");

  system.tree.remove_cell(&cell);
  assert_eq!(system.single_child(&system.user, "a"), Some(function.clone()));
  system.tree.remove_function_ref(&function);
  assert_eq!(system.single_child(&system.user, "a"), None);
}

#[test]
fn only_cells_count_as_cell_children() {
  let system = System::new();
  let parent = system.cell(&system.user, "p");
  let function = system.function_ref(&parent, "f");
  assert!(!system.tree.has_cell_children(&parent.path()));

  let children = ["c", "c", "d"].map(|name| system.cell(&parent, name));
  system.tree.remove_function_ref(&function);
  for child in &children {
    assert!(system.tree.has_cell_children(&parent.path()));
    system.tree.remove_cell(child);
    system.tree.remove_cell(child);
  }
  assert!(!system.tree.has_cell_children(&parent.path()));
}

#[test]
fn a_parent_that_is_gone_shows_no_children_and_its_children_stay_registered() {
  let system = System::new();
  let gone = system.cell(&system.user, "p");
  let child = system.cell(&gone, "c");
  system.tree.remove_cell(&gone);

  assert_eq!(system.tree.current_children_of(&gone), []);
  assert_eq!(system.single_child(&gone, "c"), None);
  assert_eq!(system.children(&gone), slice::from_ref(&child));

  let later = system.cell(&system.user, "p");
  assert_eq!(system.tree.current_children_of(&gone), []);
  assert_eq!(system.single_child(&gone, "c"), None);
  assert_eq!(system.single_child(&later, "c"), Some(child));
}

#[test]
fn a_handle_without_a_recorded_creator_has_the_parent_at_its_path_while_it_is_registered() {
  let system = System::new();
  let child = system.cell(&system.user, "a");
  assert_eq!(system.tree.parent_of(&child), Some(system.user.clone()));
  assert_eq!(system.tree.parent_of(&system.user), Some(system.root.clone()));
  assert_eq!(system.tree.parent_of(&system.root), Some(system.root.clone()));

  system.tree.remove_cell(&child);
  assert_eq!(system.tree.parent_of(&child), None);
}

#[test]
fn a_path_is_forgotten_once_nothing_is_registered_at_it_or_below_it() {
  let system = System::new();
  let parent = system.cell(&system.user, "p");
  let child = system.cell(&parent, "c");
  let function = system.function_ref(&child, "f");

  for actor in [&system.root, &child, &parent, &system.user] {
    system.tree.remove_cell(actor);
    assert!(!system.tree.holds_no_path(), "the function reference is still registered below {}", actor.path());
  }
  system.tree.remove_function_ref(&function);
  assert!(system.tree.holds_no_path());
}

#[cfg(feature = "blocking-api")]
fn address(name: &str) -> ActorRef {
  handle_at(ActorPath::from_string(&format!("pekko://LiveActors/temp/{name}")).expect("a valid path"))
}

#[cfg(feature = "blocking-api")]
#[test]
fn a_registration_sweeps_the_addresses_no_handle_reaches() {
  let tree = ActorTree::new(&SpinLockFactory);
  for n in 0..200 {
    tree.register_temp_actor(format!("gone${n}"), address(&format!("gone${n}")).downgrade());
  }
  assert!(tree.temp_actor_count() < 200, "the table keeps {} unreachable addresses", tree.temp_actor_count());

  let alive: Vec<ActorRef> = (0..100).map(|n| address(&format!("alive${n}"))).collect();
  for actor in &alive {
    tree.register_temp_actor(String::from(actor.path().name()), actor.downgrade());
  }

  for actor in &alive {
    assert_eq!(tree.temp_actor(actor.path().name()).as_ref(), Some(actor), "a reachable address is kept");
  }
}
