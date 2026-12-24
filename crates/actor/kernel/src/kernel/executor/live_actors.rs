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

//! The actor tree of a system, walked from the root by element name, for
//! thread-safe child lookups and sender-thread selection resolution.

use alloc::collections::btree_map::Entry;
use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::vec::Vec;
use core::mem;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_path::ElementName;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_ref::ParentCell;
use crate::kernel::actor::actor_ref::SingleChild;
use crate::kernel::actor::actor_ref::UidSelector;
use crate::kernel::actor::actor_ref::WeakActorRef;
use crate::kernel::sync::LockCell;
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "live_actors_test.rs"]
mod tests;

/// The smallest size of the `/temp` table at which a registration sweeps it.
#[cfg(feature = "blocking-api")]
const TEMP_SWEEP_MIN: usize = 64;

/// What is registered at an actor path.
enum Registration {
  /// The name of a child that is being created (Pekko's `ChildNameReserved`,
  /// `FaultHandling.scala:41`). It keeps the name from every other creation,
  /// and no look-up by name finds it.
  ///
  /// The child is noted here from the moment it is in the table of all actors:
  /// it may run from then on, and what it asks for its own children is looked
  /// up below its path in this tree.
  Reserved(Option<ActorRef>),
  /// A cell, or a guardian without one.
  Cell(ActorRef),
  FunctionRef(ActorRef),
}

impl Registration {
  /// Returns whether a child is being created for the name.
  fn is_reserved(&self) -> bool {
    matches!(self, Self::Reserved(_))
  }

  /// Returns whether the name is reserved, and nobody knows for whom yet.
  fn is_unclaimed(&self) -> bool {
    matches!(self, Self::Reserved(None))
  }

  /// Returns the cell that a look-up by name finds.
  fn cell(&self) -> Option<&ActorRef> {
    match self {
      | Self::Cell(actor) => Some(actor),
      | Self::Reserved(_) | Self::FunctionRef(_) => None,
    }
  }

  /// Returns the cell this place belongs to, also while its name is reserved.
  fn owner(&self) -> Option<&ActorRef> {
    match self {
      | Self::Reserved(child) => child.as_ref(),
      | Self::Cell(actor) => Some(actor),
      | Self::FunctionRef(_) => None,
    }
  }

  fn function_ref(&self) -> Option<&ActorRef> {
    match self {
      | Self::FunctionRef(actor) => Some(actor),
      | Self::Reserved(_) | Self::Cell(_) => None,
    }
  }
}

/// The records at one actor path.
///
/// Pekko keeps no table of every path: a lookup walks from the root through
/// each cell's children by name (`ActorRefProvider.scala:636-663`, `ActorRef.scala:400-420`,
/// `dungeon/ChildrenContainer.scala:120`). The tree walks the same way, one
/// element name at a time, so that no record is found by the rendered path.
/// A child is registered at the node of its own path, so the one map of the
/// node above it both finds the child by name and walks the children in the
/// order of their names, as the `TreeMap` of a `ChildrenContainer` does.
///
/// Pekko gives a name to one child at a time. A function reference may share
/// the name of a cell here, as Pekko keeps both apart
/// (`dungeon/Children.scala:37-46`), and so may a cell whose creation did not
/// reserve its name. So a node keeps every registration at its path, the
/// oldest first.
#[derive(Default)]
struct TreeNode {
  /// What is registered at this path, the oldest first.
  here: Vec<Registration>,
  /// The nodes one element below this one, by element name.
  below: BTreeMap<ElementName, TreeNode>,
  /// How many cells are registered one element below this node.
  cells_below: usize,
}

impl TreeNode {
  /// Returns the oldest cell registered at this path.
  fn cell(&self) -> Option<&ActorRef> {
    self.here.iter().find_map(Registration::cell)
  }

  /// Returns the oldest function reference registered at this path.
  fn function_ref(&self) -> Option<&ActorRef> {
    self.here.iter().find_map(Registration::function_ref)
  }

  /// Returns the handle registered at this path that has `key`, also of a child
  /// whose name is still reserved.
  fn keyed(&self, key: (u64, u32)) -> Option<&ActorRef> {
    self.here.iter().filter_map(|entry| entry.owner().or_else(|| entry.function_ref())).find(|actor| actor.key() == key)
  }

  /// Returns whether a cell has this path, or a child being created for it.
  fn name_is_taken(&self) -> bool {
    self.here.iter().any(|entry| entry.is_reserved() || entry.cell().is_some())
  }

  /// Puts `entry` after everything registered at this path.
  fn register(&mut self, entry: Registration) {
    // Nearly every path has one entry, so the list starts with room for one.
    self.here.reserve_exact(1);
    self.here.push(entry);
  }

  /// Reserves the name of this path, and returns whether it was free.
  fn reserve(&mut self) -> bool {
    let free = !self.name_is_taken();
    if free {
      self.register(Registration::Reserved(None));
    }
    free
  }

  /// Returns the cells registered one element below this node by name, as
  /// Pekko's `TreeMap` keyed by name walks them
  /// (`dungeon/ChildrenContainer.scala:120, 134-138`); the ones that share a
  /// name keep the order they were registered in.
  fn cells(&self) -> impl Iterator<Item = &ActorRef> {
    self.below.values().flat_map(|node| node.here.iter().filter_map(Registration::cell))
  }

  fn is_empty(&self) -> bool {
    self.here.is_empty() && self.below.is_empty()
  }
}

#[derive(Default)]
struct ActorTreeState {
  /// The root of each system the tree holds paths of, with the nodes below.
  roots: Vec<(ActorPath, TreeNode)>,
  /// The temporary actors under `/temp`, by name, as the children of
  /// Pekko's `VirtualPathContainer` (`ActorRef.scala:735-805`). Held weakly:
  /// a reply address that no handle reaches any more can take no reply.
  temp_children: BTreeMap<String, WeakActorRef>,
  /// The size of `temp_children` at which a registration sweeps it next.
  #[cfg(feature = "blocking-api")]
  temp_sweep_at: usize,
}

impl ActorTreeState {
  /// Returns the node at `path`, walking from its root by element name.
  fn node(&self, path: &ActorPath) -> Option<&TreeNode> {
    match path.parent_and_name() {
      | None => self.roots.iter().find(|(root, _)| root == path).map(|(_, node)| node),
      | Some((parent, name)) => self.node(parent)?.below.get(name),
    }
  }

  /// Returns the node at `path` to change, when it is there.
  fn node_mut(&mut self, path: &ActorPath) -> Option<&mut TreeNode> {
    match path.parent_and_name() {
      | None => self.roots.iter_mut().find(|(root, _)| root == path).map(|(_, node)| node),
      | Some((parent, name)) => self.node_mut(parent)?.below.get_mut(name),
    }
  }

  /// Returns the node at `path`, adding it and the nodes above it when they
  /// are not there.
  fn node_or_new(&mut self, path: &ActorPath) -> &mut TreeNode {
    match path.parent_and_name() {
      | None => {
        let index = match self.roots.iter().position(|(root, _)| root == path) {
          | Some(index) => index,
          | None => {
            self.roots.push((path.clone(), TreeNode::default()));
            self.roots.len() - 1
          },
        };
        &mut self.roots[index].1
      },
      | Some((parent, _)) => self.node_or_new(parent).below.entry(ElementName::of(path.clone())).or_default(),
    }
  }

  /// Puts `entry` at `path`, after everything registered there.
  fn register(&mut self, path: &ActorPath, entry: Registration) {
    let Some((parent, _)) = path.parent_and_name() else {
      self.node_or_new(path).register(entry);
      return;
    };
    let above = self.node_or_new(parent);
    if entry.cell().is_some() {
      above.cells_below += 1;
    }
    above.below.entry(ElementName::of(path.clone())).or_default().register(entry);
  }

  /// Takes the oldest entry at `path` that `is_meant` picks out, and forgets
  /// every node on the way that holds nothing any more.
  fn unregister(&mut self, path: &ActorPath, is_meant: impl Fn(&Registration) -> bool) -> Option<Registration> {
    let Some((parent, _)) = path.parent_and_name() else {
      let here = &mut self.node_mut(path)?.here;
      let taken = here.remove(here.iter().position(is_meant)?);
      self.forget_empty(path);
      return Some(taken);
    };
    let above = self.node_mut(parent)?;
    let Entry::Occupied(mut node) = above.below.entry(ElementName::of(path.clone())) else {
      return None;
    };
    let here = &mut node.get_mut().here;
    let taken = here.remove(here.iter().position(is_meant)?);
    if node.get().is_empty() {
      node.remove();
    }
    if taken.cell().is_some() {
      above.cells_below -= 1;
    }
    if above.is_empty() {
      self.forget_empty(parent);
    }
    Some(taken)
  }

  /// Puts `now` in the place of the reservation at `path` that `is_meant` picks
  /// out, when there is one.
  fn replace_reservation(&mut self, path: &ActorPath, is_meant: impl Fn(&Registration) -> bool, now: Registration) {
    let Some((parent, name)) = path.parent_and_name() else { return };
    let Some(above) = self.node_mut(parent) else { return };
    let here = above.below.get_mut(name).and_then(|node| node.here.iter_mut().find(|entry| is_meant(entry)));
    if let Some(reserved) = here {
      above.cells_below += usize::from(now.cell().is_some());
      *reserved = now;
    }
  }

  /// Forgets the node at `path`, and then every node above it, while they
  /// hold nothing.
  fn forget_empty(&mut self, path: &ActorPath) {
    if !self.node(path).is_some_and(TreeNode::is_empty) {
      return;
    }
    match path.parent_and_name() {
      | None => self.roots.retain(|(root, _)| root != path),
      | Some((parent, name)) => {
        if let Some(above) = self.node_mut(parent) {
          above.below.remove(name);
        }
        self.forget_empty(parent);
      },
    }
  }

  /// Returns whether `actor` is registered at its path: a stopped actor is
  /// until its parent has handled its termination.
  fn is_current(&self, actor: &ActorRef) -> bool {
    self.node(&actor.path()).is_some_and(|node| node.keyed(actor.key()).is_some())
  }

  /// Takes out the temporary actors that no handle reaches any more, once
  /// the table has grown to twice its size after the last sweep, so that a
  /// registration costs amortized constant time.
  #[cfg(feature = "blocking-api")]
  fn release_gone_temp_actors(&mut self) -> Vec<WeakActorRef> {
    if self.temp_children.len() < self.temp_sweep_at {
      return Vec::new();
    }
    let gone: Vec<String> =
      self.temp_children.iter().filter(|(_, weak)| weak.is_gone()).map(|(name, _)| name.clone()).collect();
    let released = gone.iter().filter_map(|name| self.temp_children.remove(name)).collect();
    self.temp_sweep_at = (self.temp_children.len() * 2).max(TEMP_SWEEP_MIN);
    released
  }
}

/// The live actors and parent-to-child hierarchy of one system.
///
/// Mirrors the read side of Pekko's `ChildrenContainer` together with path
/// lookup for `ActorSelection`: cell children and function references are
/// tracked under their parent path so `children()`, `child(name)`, and
/// `get_single_child(name)` can be served from a single thread-safe table
/// without borrowing the executor.
pub(crate) struct ActorTree {
  state: LockCell<ActorTreeState>,
}

impl ActorTree {
  pub(crate) fn new(locks: &dyn LockFactory) -> Self {
    Self { state: LockCell::new(locks.new_lock(), "ActorTree::state", ActorTreeState::default()) }
  }

  /// Registers the cell `actor`, or a guardian without a cell, at its path
  /// without asking whether its name is taken: as a child of the path above
  /// it, or as the root guardian.
  pub(crate) fn insert_cell(&self, actor: ActorRef) {
    self.state.with(|state| state.register(&actor.path(), Registration::Cell(actor)));
  }

  /// Takes the name of `path` for a child that is about to be created, or
  /// returns `Err(path)` when a child has it, or another creation.
  ///
  /// Mirrors `Children.reserveChild` (`dungeon/Children.scala:159-162`): from
  /// here on nobody else gets the name, and no look-up finds a child under it
  /// before [`init_child`](Self::init_child).
  pub(crate) fn reserve_child(&self, path: ActorPath) -> Result<ReservedName<'_>, ActorPath> {
    if self.state.with(|state| state.node_or_new(&path).reserve()) {
      Ok(ReservedName { tree: self, path, used: false })
    } else {
      Err(path)
    }
  }

  /// Gives a reserved name back (`dungeon/Children.scala:164-167`).
  fn unreserve_child(&self, path: &ActorPath) {
    self.state.with(|state| state.unregister(path, Registration::is_reserved));
  }

  /// Puts `child` in the place of the reservation it is noted in, which lets
  /// others find it by its name.
  ///
  /// Mirrors `Children.initChild` (`dungeon/Children.scala:169-179`): the
  /// creator of the child calls it, and so does the parent when it handles the
  /// child's `Supervise` (`ActorCell.scala:713`). Whoever comes second changes
  /// nothing, and neither does a creator whose child has ended meanwhile.
  pub(crate) fn init_child(&self, child: &ActorRef) {
    let is_its_own = |entry: &Registration| entry.is_reserved() && entry.owner() == Some(child);
    self.state.with(|state| state.replace_reservation(&child.path(), is_its_own, Registration::Cell(child.clone())));
  }

  /// Registers `actor` as the temporary actor `name` under `/temp`, and
  /// forgets the ones that no handle reaches any more.
  ///
  /// Mirrors `LocalActorRefProvider.registerTempActor`
  /// (`ActorRefProvider.scala:610-613`). [`TempActorRegistration`] is the
  /// only caller.
  ///
  /// [`TempActorRegistration`]: crate::kernel::executor::TempActorRegistration
  #[cfg(feature = "blocking-api")]
  pub(crate) fn register_temp_actor(&self, name: String, actor: WeakActorRef) {
    let released = self.state.with(|state| {
      let mut released = state.release_gone_temp_actors();
      released.extend(state.temp_children.insert(name, actor));
      released
    });
    drop(released);
  }

  /// Forgets the temporary actor `name` under `/temp` while it is `actor`.
  ///
  /// Mirrors `LocalActorRefProvider.unregisterTempActor`
  /// (`ActorRefProvider.scala:615-618`).
  #[cfg(feature = "blocking-api")]
  pub(crate) fn unregister_temp_actor(&self, name: &str, actor: &WeakActorRef) {
    let removed = self.state.with(|state| match state.temp_children.get(name) {
      | Some(registered) if registered.same_actor(actor) => state.temp_children.remove(name),
      | _ => None,
    });
    drop(removed);
  }

  /// Returns the temporary actor `name` under `/temp`, if it is registered
  /// and some handle still reaches it.
  ///
  /// Mirrors `VirtualPathContainer.getChild(name)` (`ActorRef.scala:805`):
  /// the name is matched as it is, without splitting a `#uid` off.
  pub(crate) fn temp_actor(&self, name: &str) -> Option<ActorRef> {
    let weak = self.state.with(|state| state.temp_children.get(name).cloned())?;
    weak.upgrade()
  }

  /// Takes the cell `actor` out of the tree once its parent has handled its
  /// termination, which frees its name.
  pub(crate) fn remove_cell(&self, actor: &ActorRef) {
    let is_actor = |entry: &Registration| entry.owner().is_some_and(|cell| cell.key() == actor.key());
    let removed = self.state.with(|state| state.unregister(&actor.path(), is_actor));
    drop(removed);
  }

  /// Registers the function reference `actor` at its path.
  pub(crate) fn insert_function_ref(&self, actor: ActorRef) {
    self.state.with(|state| state.register(&actor.path(), Registration::FunctionRef(actor)));
  }

  /// Takes the function reference `actor` out of the tree.
  pub(crate) fn remove_function_ref(&self, actor: &ActorRef) {
    let is_actor = |entry: &Registration| entry.function_ref().is_some_and(|function| function.key() == actor.key());
    let removed = self.state.with(|state| state.unregister(&actor.path(), is_actor));
    drop(removed);
  }

  /// Returns the parent of `actor` in this tree.
  ///
  /// Mirrors `InternalActorRef.getParent`, which a stopped actor still
  /// answers with the parent that created it (`ActorRef.scala:387`): the
  /// handle found at the parent's path is the parent only when it is the
  /// one `actor` records as its creator, so a stopped `actor` whose parent
  /// was replaced has none here. Only the guardians and dead letters record
  /// no creator. The path of their parent is the root, where the root guardian
  /// is the one cell, so it is their parent while the tree records them.
  pub(crate) fn parent_of(&self, actor: &ActorRef) -> Option<ActorRef> {
    let parent_path = actor.path().parent();
    self.state.with(|state| {
      let at_parent = state.node(&parent_path)?;
      let parent = match actor.parent_key() {
        // The creator is found by its key, so another handle that shares the
        // parent's path (a later function reference or incarnation) is never
        // taken for it, and a creator that is gone leaves none.
        | Some(creator) => at_parent.keyed(creator),
        | None => at_parent.cell().or_else(|| at_parent.function_ref()).filter(|_| state.is_current(actor)),
      };
      parent.cloned()
    })
  }

  /// Returns the cell child of `parent_path` named `name`, if any.
  pub(crate) fn child_of(&self, parent_path: &ActorPath, name: &str) -> Option<ActorRef> {
    self.state.with(|state| state.node(parent_path)?.below.get(name)?.cell().cloned())
  }

  /// Resolves `path` in the tree, matching a cell child first and falling back
  /// to a function reference, subject to `requested`
  /// (`ActorRefProvider.scala:636-655`, `ActorRef.scala:400-420`,
  /// `dungeon/Children.scala:230-245`).
  ///
  /// Does not check whether the matched actor has closed its mailbox: a child
  /// stays reachable until its parent handles its termination and removes its
  /// name (`dungeon/FaultHandling.scala:327-328`).
  pub(crate) fn resolve_path(&self, path: &ActorPath, requested: UidSelector) -> Option<ActorRef> {
    self.state.with(|state| {
      let node = state.node(path)?;
      let picked = SingleChild::pick_from(
        ParentCell::Current,
        node.cell().map(ActorRef::actor_uid),
        node.function_ref().map(ActorRef::actor_uid),
        requested,
      );
      match picked {
        | SingleChild::Cell => node.cell(),
        | SingleChild::FunctionRef => node.function_ref(),
        | SingleChild::Nobody => None,
      }
      .cloned()
    })
  }

  /// Returns the child of `parent` named `name` that `requested` admits,
  /// matching a cell child first and falling back to a function reference.
  ///
  /// Mirrors `Children.getSingleChild` on the cell of `parent`
  /// (`dungeon/Children.scala:230-243`): an undefined uid admits any
  /// incarnation, and a `parent` that is no longer the incarnation the tree
  /// records at its path has no children, as a terminated cell has none.
  /// [`SingleChild::pick_from`] makes the decision.
  pub(crate) fn get_single_child(&self, parent: &ActorRef, name: &str, requested: UidSelector) -> Option<ActorRef> {
    self.state.with(|state| {
      let at_parent = state.node(&parent.path())?;
      let parent_cell = ParentCell::from_current(at_parent.keyed(parent.key()).is_some());
      let child = at_parent.below.get(name)?;
      let picked = SingleChild::pick_from(
        parent_cell,
        child.cell().map(ActorRef::actor_uid),
        child.function_ref().map(ActorRef::actor_uid),
        requested,
      );
      match picked {
        | SingleChild::Cell => child.cell(),
        | SingleChild::FunctionRef => child.function_ref(),
        | SingleChild::Nobody => None,
      }
      .cloned()
    })
  }

  /// Returns a snapshot of every cell child of `parent`, by name, or nothing
  /// when `parent` is no longer the incarnation the tree records at its path.
  pub(crate) fn current_children_of(&self, parent: &ActorRef) -> Vec<ActorRef> {
    self.state.with(|state| {
      if !ParentCell::from_current(state.is_current(parent)).sees_children() {
        return Vec::new();
      }
      state.node(&parent.path()).map(|node| node.cells().cloned().collect()).unwrap_or_default()
    })
  }

  /// Returns a snapshot of every cell child under `parent_path`, by name,
  /// excluding function references.
  pub(crate) fn children_of(&self, parent_path: &ActorPath) -> Vec<ActorRef> {
    self.state.with(|state| state.node(parent_path).map(|node| node.cells().cloned().collect()).unwrap_or_default())
  }

  /// Returns whether `parent_path` holds a cell child, without taking a
  /// snapshot of them.
  pub(crate) fn has_cell_children(&self, parent_path: &ActorPath) -> bool {
    self.state.with(|state| state.node(parent_path).is_some_and(|node| node.cells_below > 0))
  }

  /// Forgets every actor and child record, for a system that terminates.
  pub(crate) fn clear(&self) {
    let cleared = self.state.with(mem::take);
    drop(cleared);
  }
}

/// The name a parent keeps for a child while the child is being created.
///
/// Pekko's `makeChild` reserves the name before it creates the child, and
/// overwrites the reservation with the child once the child is ready to be
/// found. It gives the name back when the creation throws
/// (`dungeon/Children.scala:316-348`), which is what dropping this value does.
pub(crate) struct ReservedName<'t> {
  tree: &'t ActorTree,
  path: ActorPath,
  /// Whether the place belongs to the child, and goes when the child ends.
  used: bool,
}

impl ReservedName<'_> {
  /// Returns the path of the child that gets the name.
  pub(crate) fn path(&self) -> &ActorPath {
    &self.path
  }

  /// Puts `child` in the place of the reservation, which lets others find it.
  /// Everything `child` has to handle before their messages is queued by then.
  pub(crate) fn init_child(self, child: ActorRef) {
    self.give(Registration::Cell(child));
  }

  /// Notes `child` in its reservation. `child` may run from here on, but others
  /// find it by its name only after [`ActorTree::init_child`].
  pub(crate) fn note_child(self, child: ActorRef) {
    self.give(Registration::Reserved(Some(child)));
  }

  fn give(mut self, now: Registration) {
    self.used = true;
    self.tree.state.with(|state| state.replace_reservation(&self.path, Registration::is_unclaimed, now));
  }
}

impl Drop for ReservedName<'_> {
  fn drop(&mut self) {
    if !self.used {
      self.tree.unreserve_child(&self.path);
    }
  }
}
