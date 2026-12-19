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

//! A path-based address whose target is resolved when the message is
//! delivered.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::string::ToString;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;
use core::hash::Hash;
use core::hash::Hasher;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_ref::UidSelector;
use crate::kernel::actor::actor_ref::UNDEFINED_UID;
use crate::kernel::actor::dead_letter::DeadLettersShared;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Identify;
use crate::kernel::executor::ActorTree;
use crate::kernel::executor::BoundaryGate;
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::sync::Weak;
use crate::kernel::text::glob::GlobPattern;

#[cfg(test)]
#[path = "actor_selection_value_test.rs"]
mod tests;

/// One compiled path element in an [`ActorSelection`].
///
/// Mirrors `org.apache.pekko.actor.SelectionPathElement` (`SelectParent`,
/// `SelectChildName`, `SelectChildPattern`).
#[derive(Clone)]
pub(crate) enum SelectionPathElement {
  Parent,
  ChildName(String),
  ChildPattern { raw: String, pattern: Arc<GlobPattern> },
}

impl SelectionPathElement {
  fn as_str(&self) -> &str {
    match self {
      | Self::Parent => "..",
      | Self::ChildName(name) => name.as_str(),
      | Self::ChildPattern { raw, .. } => raw.as_str(),
    }
  }
}

/// The name under the root guardian of the container of temporary actors.
///
/// Mirrors `LocalActorRefProvider.tempNode` (`ActorRefProvider.scala:437`).
const TEMP_CONTAINER: &str = "temp";

fn parse_elements(path: &ActorPath) -> Vec<SelectionPathElement> {
  path
    .elements()
    .into_iter()
    .filter(|element| !element.is_empty())
    .map(|element| {
      if element.contains('?') || element.contains('*') {
        let pattern = Arc::new(GlobPattern::new(&element));
        SelectionPathElement::ChildPattern { raw: element, pattern }
      } else if element == ".." {
        SelectionPathElement::Parent
      } else {
        SelectionPathElement::ChildName(element)
      }
    })
    .collect()
}

/// Splits a `name#uid` element into the name and the uid it asks for, an
/// element without `#` asking for any incarnation.
///
/// Mirrors `ActorCell.splitNameAndUid`.
///
/// # Panics
///
/// Panics when the text after `#` is not an `i32`, where the original's
/// `Integer.valueOf` throws a `NumberFormatException` out of the `tell`.
fn split_name_and_uid(element: &str) -> (&str, UidSelector) {
  match element.split_once('#') {
    | None => (element, UidSelector::ANY),
    | Some((name, uid)) => match uid.parse() {
      | Ok(uid) => (name, UidSelector::from_raw(uid)),
      | Err(_) => panic!("invalid actor selection UID suffix after #"),
    },
  }
}

/// Builds the path of the empty reference an unresolved selection goes to.
///
/// Mirrors `ref.path / sel.elements.map(_.toString)` in
/// `ActorSelection.deliverSelection`: Pekko's `ActorPath./` splits a `#uid`
/// off each element (`ActorCell.splitNameAndUid`), so an element that a string
/// path carried with a fragment names the actor without it.
fn build_empty_path(anchor_path: &ActorPath, elements: &[SelectionPathElement]) -> ActorPath {
  elements.iter().fold(anchor_path.clone(), |acc, element| {
    let name = element.as_str().split('#').next().unwrap_or_default();
    acc.with_child(name)
  })
}

/// The envelope a selection posts to its shard when a path cannot be resolved
/// directly on the sender's thread.
///
/// Mirrors `org.apache.pekko.actor.ActorSelectionMessage`: carries the anchor
/// path, remaining selection elements, payload, sender, and whether a prior
/// wildcard branch fanned out to multiple children.
#[derive(Clone)]
pub(crate) struct ActorSelectionMessage {
  anchor_path: ActorPath,
  elements: Vec<SelectionPathElement>,
  message: Message,
  sender: ActorRef,
  wildcard_fan_out: bool,
}

impl ActorSelectionMessage {
  /// Returns the unresolved path for the empty reference.
  pub(crate) fn unresolved_path(&self) -> ActorPath {
    build_empty_path(&self.anchor_path, &self.elements)
  }

  /// Returns the message the delivery hands on.
  pub(crate) fn message(&self) -> &Message {
    &self.message
  }

  /// Returns the actor that sent the message.
  pub(crate) fn sender(&self) -> &ActorRef {
    &self.sender
  }

  /// Returns whether this selection has already fanned out across multiple
  /// wildcard branches.
  pub(crate) fn wildcard_fan_out(&self) -> bool {
    self.wildcard_fan_out
  }
}

struct ActorSelectionInner {
  boundary: Arc<dyn ShardBoundary>,
  gate: BoundaryGate,
  carrier: ActorRef,
  anchor: ActorRef,
  path: ActorPath,
  elements: Vec<SelectionPathElement>,
  actors: Weak<ActorTree>,
}

/// An address that names its target by path.
///
/// Mirrors `org.apache.pekko.actor.ActorSelection` for the local scope of
/// this port. The selection never borrows the executor, which is what makes
/// it safe to use from inside an actor's `receive`, and it keeps the
/// selection `Send`.
///
/// When `tell` is called, the selection walks the shared [`ActorTree`] on the
/// sender's thread, mirroring Pekko's `deliverSelection`: exact names use
/// `get_single_child` (cell children first, then function references),
/// wildcard patterns (`*` and `?`) match cell children only, and `..` steps to
/// the parent. Any unresolved branch when `wildcard_fan_out` is false is
/// posted to the shard boundary so the dead letter rules route it with an
/// empty reference for that path as the recipient.
pub struct ActorSelection {
  inner: Arc<ActorSelectionInner>,
}

impl ActorSelection {
  pub(crate) fn new(
    boundary: Arc<dyn ShardBoundary>,
    gate: BoundaryGate,
    carrier: ActorRef,
    anchor: ActorRef,
    path: ActorPath,
    actors: Weak<ActorTree>,
  ) -> Self {
    let elements = parse_elements(&path);
    Self { inner: Arc::new(ActorSelectionInner { boundary, gate, carrier, anchor, path, elements, actors }) }
  }

  /// Constructs a selection relative to `anchor` from a `/`-separated `path`.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorSelection.apply(anchorRef, path)`.
  /// Repeated, leading, and trailing `/` characters are ignored, matching
  /// Pekko's `path.split("/+")` followed by empty-element filtering.
  pub fn from_path(anchor: ActorRef, path: &str) -> Self {
    Self::from_elements(anchor, path.split('/'))
  }

  /// Constructs a selection relative to `anchor` from path `elements`.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorSelection.apply(anchorRef, elements)`.
  /// Empty elements are discarded; elements containing `*` or `?` become
  /// wildcard patterns, `..` steps to the parent, and all other elements select
  /// a child by name.
  pub fn from_elements<I, S>(anchor: ActorRef, elements: I) -> Self
  where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
  {
    let elements: Vec<String> = elements
      .into_iter()
      .map(|element| String::from(element.as_ref()))
      .filter(|element| !element.is_empty())
      .collect();
    match anchor.system_tables() {
      | Some(tables) => tables.anchored_selection(anchor, elements),
      | None => Self::new(
        Arc::from(Box::new(NoOpBoundary) as Box<dyn ShardBoundary>),
        BoundaryGate::closed(),
        anchor.clone(),
        anchor.clone(),
        ActorPath::new(anchor.path().root().clone(), elements),
        Weak::new(),
      ),
    }
  }

  /// Returns the path this selection resolves.
  pub fn path(&self) -> ActorPath {
    self.inner.path.clone()
  }

  /// Returns the local anchor reference for this selection.
  pub(crate) fn anchor(&self) -> &ActorRef {
    &self.inner.anchor
  }

  /// Sends `message` to the actor(s) this selection resolves to, naming
  /// `sender` as the sender.
  pub fn tell<M: Any + Send + Sync>(&self, message: M, sender: ActorRef) {
    self.send_message(Message::new(message), sender);
  }

  /// Sends `message` to the actor(s) this selection resolves to, keeping the
  /// sender of the delivery being handled.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorSelection.forward`, which is
  /// `tell(message, context.sender())`.
  pub fn forward(&self, message: Message, context: &mut ActorContext<'_>) {
    self.send_message(message, context.sender());
  }

  /// Returns the selection as a URI fragment fit for storing and recreating
  /// it: the anchor's path with its address, then the path elements.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorSelection.toSerializationFormat`.
  /// The original writes the anchor's path with the provider's default
  /// address; a local anchor's path already carries the system's own
  /// address, which is that default address for a local provider.
  pub fn to_serialization_format(&self) -> String {
    let mut builder = self.anchor().path().to_string();
    if !self.inner.elements.is_empty() {
      if !builder.ends_with('/') {
        builder.push('/');
      }
      builder.push_str(&self.elements_string());
    }
    builder
  }

  fn elements_string(&self) -> String {
    self.inner.elements.iter().map(SelectionPathElement::as_str).collect::<Vec<_>>().join("/")
  }

  /// Sends an already-boxed `message` to the actor(s) this selection resolves
  /// to, naming `sender` as the sender.
  pub(crate) fn send_message(&self, message: Message, sender: ActorRef) {
    if self.inner.elements.is_empty() {
      self.anchor().send_message(message, sender);
      return;
    }
    if self.anchor().is_empty_local() && !self.anchor().is_dead_letters() {
      self.post_unresolved(self.anchor().path(), Vec::new(), message, sender, false);
      return;
    }
    if !self.anchor().has_cell() {
      Self::hand_over(self.anchor(), &self.inner.elements, message, sender, false);
      return;
    }
    let Some(actors) = self.inner.actors.upgrade() else {
      let root_path = ActorPath::from_root(self.inner.path.root().clone());
      self.post_unresolved(root_path, self.inner.elements.clone(), message, sender, false);
      return;
    };
    self.deliver_selection(&actors, self.anchor().clone(), &self.inner.elements, message, sender, false);
  }

  fn deliver_selection(
    &self,
    actors: &ActorTree,
    anchor: ActorRef,
    elements: &[SelectionPathElement],
    message: Message,
    sender: ActorRef,
    wildcard_fan_out: bool,
  ) {
    if elements.is_empty() {
      anchor.send_message(message, sender);
      return;
    }

    let mut current = anchor.clone();
    for (index, element) in elements.iter().enumerate() {
      if !current.has_cell() && !current.is_empty_local() {
        Self::hand_over(&current, &elements[index..], message, sender, wildcard_fan_out);
        return;
      }
      let is_last = index + 1 == elements.len();
      match element {
        | SelectionPathElement::Parent => {
          let Some(parent) = actors.parent_of(&current) else {
            if !wildcard_fan_out {
              self.post_unresolved(anchor.path(), elements.to_vec(), message, sender, false);
            }
            return;
          };
          if is_last {
            parent.send_message(message, sender);
            return;
          }
          current = parent;
        },
        | SelectionPathElement::ChildName(element) if element == TEMP_CONTAINER && current.path().is_root() => {
          self.deliver_to_temp(actors, &current, &elements[index + 1..], message, sender, wildcard_fan_out);
          return;
        },
        | SelectionPathElement::ChildName(element) => {
          let (name, uid) = split_name_and_uid(element);
          let Some(child) = actors.get_single_child(&current, name, uid) else {
            if !wildcard_fan_out {
              self.post_unresolved(anchor.path(), elements.to_vec(), message, sender, false);
            }
            return;
          };
          if is_last {
            child.send_message(message, sender);
            return;
          }
          current = child;
        },
        | SelectionPathElement::ChildPattern { pattern, .. } => {
          let matching: Vec<ActorRef> = actors
            .current_children_of(&current)
            .into_iter()
            .filter(|child| pattern.matches(child.path().name()))
            .collect();
          if matching.is_empty() {
            if !wildcard_fan_out {
              self.post_unresolved(anchor.path(), elements.to_vec(), message, sender, false);
            }
            return;
          }
          if is_last {
            for child in matching {
              child.send_message(message.clone(), sender.clone());
            }
            return;
          }
          let remaining = &elements[index + 1..];
          let next_fan_out = wildcard_fan_out || matching.len() > 1;
          for child in matching {
            self.deliver_selection(actors, child, remaining, message.clone(), sender.clone(), next_fan_out);
          }
          return;
        },
      }
    }
  }

  /// Delivers the elements below `/temp` as Pekko's `VirtualPathContainer`
  /// does (`ActorRef.scala:746-771`): only one child name, of a registered
  /// temporary actor, reaches it, and any other element, a missing child or
  /// a grandchild goes to an empty reference under `/temp`. The root
  /// guardian hands the selection to the container at the name `temp`
  /// (`ActorRefProvider.scala:554-555`) and the walk does not come back
  /// (`ActorSelection.scala:264-266`). A selection of `/temp` itself is
  /// dropped, as the container's `MinimalActorRef.!` drops it.
  fn deliver_to_temp(
    &self,
    actors: &ActorTree,
    root: &ActorRef,
    elements: &[SelectionPathElement],
    message: Message,
    sender: ActorRef,
    wildcard_fan_out: bool,
  ) {
    let Some(head) = elements.first() else {
      return;
    };
    let child = match head {
      | SelectionPathElement::ChildName(name) => actors.temp_actor(name),
      | SelectionPathElement::Parent | SelectionPathElement::ChildPattern { .. } => None,
    };
    match child {
      | Some(child) if elements.len() == 1 => child.send_message(message, sender),
      | _ if wildcard_fan_out => {},
      | _ => {
        let container = root.path().with_child(TEMP_CONTAINER);
        self.post_unresolved(container, elements.to_vec(), message, sender, false);
      },
    }
  }

  /// Sends the selection of the `remaining` elements to `target`, which has
  /// no cell to walk from.
  ///
  /// Mirrors the `case _` of `ActorSelection.deliverSelection`
  /// (`ActorSelection.scala:264-267`): a reference without a cell gets
  /// `sel.copy(elements = iter.toVector)` and handles it as any message, so
  /// an ask reply address completes with it and a function reference hands
  /// it to its function.
  fn hand_over(
    target: &ActorRef,
    remaining: &[SelectionPathElement],
    message: Message,
    sender: ActorRef,
    wildcard_fan_out: bool,
  ) {
    let selection = ActorSelectionMessage {
      anchor_path: target.path(),
      elements: remaining.to_vec(),
      message,
      sender: sender.clone(),
      wildcard_fan_out,
    };
    target.send_message(Message::new(selection), sender);
  }

  /// Hands a selection that matched no actor to the dead letter rules.
  ///
  /// An `Identify` is answered with `ActorIdentity(_, None)` here, on the
  /// sender's thread, as Pekko's `deliverSelection` tells the empty
  /// reference, whose `specialHandle` replies at once
  /// (`ActorSelection.scala:232-235`, `ActorRef.scala:676-681`). Posting it
  /// to the boundary instead left `resolve_one` waiting for its whole timeout
  /// on a thread-pool system that nothing drives (#1748).
  fn post_unresolved(
    &self,
    anchor_path: ActorPath,
    elements: Vec<SelectionPathElement>,
    message: Message,
    sender: ActorRef,
    wildcard_fan_out: bool,
  ) {
    if let Some(identify) = message.downcast_ref::<Identify>() {
      DeadLettersShared::reply_identity(identify, &sender, &self.inner.carrier);
      return;
    }
    let selection = ActorSelectionMessage { anchor_path, elements, message, sender, wildcard_fan_out };
    let envelope = Envelope::new(self.inner.carrier.clone(), Message::new(selection), self.inner.carrier.clone());
    self.inner.gate.post(&*self.inner.boundary, envelope);
  }
}

impl Clone for ActorSelection {
  fn clone(&self) -> Self {
    Self { inner: Arc::clone(&self.inner) }
  }
}

impl fmt::Debug for ActorSelection {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ActorSelection").field("anchor", &self.inner.anchor).field("path", &self.inner.path).finish()
  }
}

impl PartialEq for ActorSelection {
  fn eq(&self, other: &Self) -> bool {
    self.inner.anchor == other.inner.anchor && self.inner.path == other.inner.path
  }
}

impl Eq for ActorSelection {}

impl Hash for ActorSelection {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.inner.anchor.hash(state);
    self.inner.path.hash(state);
  }
}

/// Mirrors `org.apache.pekko.actor.ActorSelection.toString`:
/// `ActorSelection[Anchor(<anchor path>#<uid>), Path(/<elements>)]`, where
/// `#<uid>` appears only when the anchor names an incarnation.
impl fmt::Display for ActorSelection {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let anchor = self.anchor();
    write!(f, "ActorSelection[Anchor({}", anchor.path())?;
    if anchor.uid() != UNDEFINED_UID {
      write!(f, "#{}", anchor.uid())?;
    }
    write!(f, "), Path(/{})]", self.elements_string())
  }
}
