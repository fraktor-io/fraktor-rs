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

use super::selection_walk::SelectionWalk;
use super::ActorSelection;
use super::ActorSelectionMessage;
use super::InvalidSelectionElementError;
use super::SelectionPathElement;
use alloc::format;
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
use crate::kernel::message::{Message, SystemOf, UntakenMessage};
use crate::kernel::sync::Arc;
use crate::kernel::sync::Weak;
use fraktor_actor_domain::actor::{ActorPathUid, SelectionElementVerdict};

#[cfg(test)]
#[path = "actor_selection_impl_test.rs"]
mod tests;
/// The name under the root guardian of the container of temporary actors.
///
/// Mirrors `LocalActorRefProvider.tempNode` (`ActorRefProvider.scala:437`).
const TEMP_CONTAINER: &str = "temp";

fn parse_elements(path: &ActorPath) -> Vec<SelectionPathElement> {
  path.elements().into_iter().filter(|element| !element.is_empty()).map(SelectionPathElement::parse).collect()
}

/// Splits a `name#uid` element into the name and the uid it asks for, an
/// element without `#` asking for any incarnation. The uid is `None` when the
/// text after the first `#` is not an `i32`.
///
/// Mirrors `ActorCell.splitNameAndUid` (`ActorCell.scala:399-403`).
fn split_name_and_uid(element: &str) -> (&str, Option<UidSelector>) {
  match element.split_once('#') {
    | None => (element, Some(UidSelector::ANY)),
    | Some((name, uid)) => (name, ActorPathUid::parse(uid).map(|uid| UidSelector::from_raw(uid.get()))),
  }
}

/// Reads the element that selects one child.
///
/// # Errors
///
/// Returns [`InvalidSelectionElementError::InvalidUid`] when the uid is not an
/// `i32`, where the original's `Integer.valueOf` throws a
/// `NumberFormatException` (`ActorCell.scala:399-403`).
fn read_child_name(element: &str) -> Result<(&str, UidSelector), InvalidSelectionElementError> {
  let (name, uid) = split_name_and_uid(element);
  judged(SelectionElementVerdict::for_lookup(uid.is_some()), element, name)?;
  Ok((name, uid.unwrap_or(UidSelector::ANY)))
}

fn judged(verdict: SelectionElementVerdict, element: &str, name: &str) -> Result<(), InvalidSelectionElementError> {
  match verdict {
    | SelectionElementVerdict::Name => Ok(()),
    | SelectionElementVerdict::InvalidUid => Err(InvalidSelectionElementError::InvalidUid(element.to_string())),
    | SelectionElementVerdict::PathSeparator => Err(InvalidSelectionElementError::PathSeparator(name.to_string())),
  }
}

/// Builds the path of the empty reference an unresolved selection goes to.
///
/// Mirrors `anchor.path / sel.elements.map(_.toString)` in
/// `ActorSelection.deliverSelection` (`ActorSelection.scala:218-222`): Pekko's
/// `ActorPath./` leaves out an empty element (`ActorPath.scala:231-232`) and
/// splits a `#uid` off any other, so an element that a string path carried
/// with a fragment names the actor without it.
///
/// # Errors
///
/// Returns the error of the first element whose name holds a `/`
/// (`ActorPath.scala:359-360`) or, in a selection that was `received`, whose
/// uid is not an `i32` (`ActorCell.scala:399-403`).
fn build_empty_path(
  anchor_path: &ActorPath,
  elements: &[SelectionPathElement],
  received: bool,
) -> Result<ActorPath, InvalidSelectionElementError> {
  elements.iter().map(SelectionPathElement::as_str).filter(|element| !element.is_empty()).try_fold(
    anchor_path.clone(),
    |path, element| {
      let (name, uid) = split_name_and_uid(element);
      let verdict = if received {
        SelectionElementVerdict::for_received_path(uid.is_some(), name.contains('/'))
      } else {
        SelectionElementVerdict::for_told_path(name.contains('/'))
      };
      judged(verdict, element, name)?;
      Ok(path.child(name.to_string()))
    },
  )
}

pub(super) struct ActorSelectionInner {
  gate: BoundaryGate,
  carrier: ActorRef,
  anchor: ActorRef,
  path: ActorPath,
  elements: Vec<SelectionPathElement>,
  actors: Weak<ActorTree>,
}

impl ActorSelection {
  pub(crate) fn new(
    gate: BoundaryGate,
    carrier: ActorRef,
    anchor: ActorRef,
    path: ActorPath,
    actors: Weak<ActorTree>,
  ) -> Self {
    let elements = parse_elements(&path);
    Self { inner: Arc::new(ActorSelectionInner { gate, carrier, anchor, path, elements, actors }) }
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
        BoundaryGate::detached(),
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

  /// Returns the reference that the elements of this selection start from.
  ///
  /// Mirrors `ActorSelection.anchor` (`ActorSelection.scala:42`). It is remote for a selection in another system.
  pub fn anchor(&self) -> &ActorRef {
    &self.inner.anchor
  }

  /// Returns the path elements of this selection as text that starts with `/`
  /// and separates them with `/`, without the anchor.
  ///
  /// Mirrors `ActorSelection.pathString` (`ActorSelection.scala:130`).
  #[must_use]
  pub fn path_string(&self) -> String {
    format!("/{}", self.elements_string())
  }

  /// Sends `message` to the actor(s) this selection resolves to, naming
  /// `sender` as the sender.
  ///
  /// # Panics
  ///
  /// Panics where the original throws out of `tell` for an element that is no
  /// name: when the lookup of a child reads a uid that is not an `i32`
  /// (`ActorCell.scala:399-403`), or when the message becomes a dead letter
  /// whose path holds a name with a `/` (`ActorPath.scala:359-360`). Only
  /// elements that this program gave the selection itself can do so. A
  /// selection that arrives as a message fails the actor that receives it
  /// instead. The panic message gives the reason and leaves out the text of the
  /// element, because a panic message usually ends up in a log.
  ///
  /// A uid that is not an `i32` in an element that no lookup reads, such as one
  /// behind a missing actor, does not panic: the message is a dead letter for
  /// the path without the uid. The original throws here too, which `tell`
  /// cannot report until it returns a `Result` (#3040).
  pub fn tell<M: Any + Send + Sync>(&self, message: M, sender: ActorRef) {
    self.send_message(Message::new(message), sender);
  }

  /// Sends `message` to the actor(s) this selection resolves to, keeping the
  /// sender of the delivery being handled.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorSelection.forward`, which is
  /// `tell(message, context.sender())`.
  ///
  /// # Panics
  ///
  /// Panics as [`tell`](Self::tell) does.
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
  ///
  /// # Panics
  ///
  /// Panics as [`tell`](Self::tell) does.
  pub(crate) fn send_message(&self, message: Message, sender: ActorRef) {
    if let Err(error) = self.deliver(message, sender) {
      panic!("{}", error.reason());
    }
  }

  fn deliver(&self, message: Message, sender: ActorRef) -> Result<(), InvalidSelectionElementError> {
    let system = || self.inner.gate.system_tables();
    self.start(&self.inner.elements, UntakenMessage::new(message, &system), sender, SelectionWalk::TOLD)
  }

  /// Delivers `message` to what `elements` select from this selection's anchor,
  /// which can be a reference without a cell or of a system that is gone.
  ///
  /// The walk may end without a receiver. What it drops then goes as an [`UntakenMessage`] does.
  fn start(
    &self,
    elements: &[SelectionPathElement],
    message: UntakenMessage<SystemOf<'_>>,
    sender: ActorRef,
    walk: SelectionWalk,
  ) -> Result<(), InvalidSelectionElementError> {
    if elements.is_empty() {
      message.send_to(self.anchor(), sender);
      return Ok(());
    }
    if self.anchor().is_empty_local() && !self.anchor().is_dead_letters() {
      // Behind a pattern nobody answers for an empty reference (`ActorRef.scala:676-679`).
      if walk.fanned_out && message.downcast_ref::<Identify>().is_some() {
        return Ok(());
      }
      return self.post_unresolved(&self.anchor().path(), &[], message, sender, walk);
    }
    if !self.anchor().has_cell() {
      Self::hand_over(self.anchor(), elements, message, sender, walk.fanned_out);
      return Ok(());
    }
    let Some(actors) = self.inner.actors.upgrade() else {
      let root_path = ActorPath::from_root(self.inner.path.root().clone());
      return self.post_unresolved(&root_path, elements, message, sender, walk);
    };
    self.walk(&actors, self.anchor().clone(), elements, message, sender, walk)
  }

  /// Goes on from this selection's anchor with a selection that arrived there
  /// as a message.
  ///
  /// Mirrors the call of `ActorSelection.deliverSelection` in
  /// `ActorCell.receiveSelection` (`ActorCell.scala:606-607`).
  ///
  /// # Errors
  ///
  /// Returns the error of an element that is no name. The elements may come
  /// from another system, which has not checked them.
  pub(crate) fn resume(
    &self,
    actors: &ActorTree,
    selection: &ActorSelectionMessage,
    sender: ActorRef,
  ) -> Result<(), InvalidSelectionElementError> {
    let system = || self.inner.gate.system_tables();
    let message = UntakenMessage::new(selection.message().clone(), &system as SystemOf<'_>);
    let walk = SelectionWalk::received(selection.wildcard_fan_out());
    self.walk(actors, self.anchor().clone(), selection.elements(), message, sender, walk)
  }

  /// Goes on from `anchor` with `selection`, which arrived from another
  /// system, on this thread, so that a busy anchor does not hold it up.
  ///
  /// Mirrors the call of `ActorSelection.deliverSelection`
  /// (`ActorSelection.scala:203-271`) in `MessageDispatcher.scala:92-93`. Like
  /// its Pekko counterpart, this is an internal API and not a user-facing
  /// promise.
  ///
  /// # Errors
  ///
  /// Returns the error of an element that is no name, where the original
  /// throws. The other system has not checked the elements.
  #[doc(hidden)]
  pub fn deliver_selection(
    anchor: &ActorRef,
    sender: ActorRef,
    selection: &ActorSelectionMessage,
  ) -> Result<(), InvalidSelectionElementError> {
    let walk = SelectionWalk::received(selection.wildcard_fan_out());
    let anchored = Self::from_elements::<_, &str>(anchor.clone(), []);
    let system = || anchored.inner.gate.system_tables();
    anchored.start(selection.elements(), UntakenMessage::new(selection.message().clone(), &system), sender, walk)
  }

  fn walk(
    &self,
    actors: &ActorTree,
    anchor: ActorRef,
    elements: &[SelectionPathElement],
    message: UntakenMessage<SystemOf<'_>>,
    sender: ActorRef,
    walk: SelectionWalk,
  ) -> Result<(), InvalidSelectionElementError> {
    if elements.is_empty() {
      message.send_to(&anchor, sender);
      return Ok(());
    }

    let mut current = anchor.clone();
    for (index, element) in elements.iter().enumerate() {
      if !current.has_cell() && !current.is_empty_local() {
        Self::hand_over(&current, &elements[index..], message, sender, walk.fanned_out);
        return Ok(());
      }
      let is_last = index + 1 == elements.len();
      match element {
        | SelectionPathElement::Parent => {
          let Some(parent) = current.parent_if_live() else {
            if !walk.fanned_out {
              self.post_unresolved(&anchor.path(), elements, message, sender, walk)?;
            }
            return Ok(());
          };
          if is_last {
            message.send_to(&parent, sender);
            return Ok(());
          }
          current = parent;
        },
        | SelectionPathElement::ChildName(element) if element == TEMP_CONTAINER && current.path().is_root() => {
          let below = &elements[index + 1..];
          return self.deliver_to_temp(actors, &current, below, message, sender, walk);
        },
        | SelectionPathElement::ChildName(element) => {
          let (name, uid) = read_child_name(element)?;
          let Some(child) = current.get_single_child(name, uid) else {
            if !walk.fanned_out {
              self.post_unresolved(&anchor.path(), elements, message, sender, walk)?;
            }
            return Ok(());
          };
          if is_last {
            message.send_to(&child, sender);
            return Ok(());
          }
          current = child;
        },
        | SelectionPathElement::ChildPattern(pattern) => {
          let matching: Vec<ActorRef> =
            current.current_children().into_iter().filter(|child| pattern.matches(child.path().name())).collect();
          if matching.is_empty() {
            if !walk.fanned_out {
              self.post_unresolved(&anchor.path(), elements, message, sender, walk)?;
            }
            return Ok(());
          }
          if is_last {
            for child in matching {
              message.share().send_to(&child, sender.clone());
            }
            return Ok(());
          }
          let remaining = &elements[index + 1..];
          let next_walk = walk.after_pattern(matching.len());
          for child in matching {
            self.walk(actors, child, remaining, message.share(), sender.clone(), next_walk)?;
          }
          return Ok(());
        },
      }
    }
    Ok(())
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
    message: UntakenMessage<SystemOf<'_>>,
    sender: ActorRef,
    walk: SelectionWalk,
  ) -> Result<(), InvalidSelectionElementError> {
    let Some(head) = elements.first() else {
      return Ok(());
    };
    let child = match head {
      | SelectionPathElement::ChildName(name) => actors.temp_actor(name),
      | SelectionPathElement::Parent | SelectionPathElement::ChildPattern(_) => None,
    };
    match child {
      | Some(child) if elements.len() == 1 => message.send_to(&child, sender),
      | _ if walk.fanned_out => {},
      | _ => {
        // The container tells the empty reference the message itself and not
        // the selection (`ActorRef.scala:761-769`).
        if let Some(tables) = self.inner.gate.system_tables() {
          let path = build_empty_path(&root.path().with_child(TEMP_CONTAINER), elements, walk.received)?;
          message.send_to(&tables.empty_ref(path), sender);
        }
      },
    }
    Ok(())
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
    message: UntakenMessage<SystemOf<'_>>,
    sender: ActorRef,
    wildcard_fan_out: bool,
  ) {
    message.give_to(|message| {
      let selection = ActorSelectionMessage::new(message, remaining.to_vec(), wildcard_fan_out);
      target.send_message(Message::new(selection), sender);
    });
  }

  /// Hands a selection that matched no actor to the dead letter rules, on
  /// the sender's thread. Which thread publishes the `DeadLetter` depends on
  /// the system's trampoline (see [`ActorRef::tell`]).
  ///
  /// Pekko's `deliverSelection` tells the empty reference, which answers an
  /// `Identify` with `ActorIdentity(_, None)` and publishes a `DeadLetter`
  /// for anything else, both at once (`ActorSelection.scala:232-235`,
  /// `ActorRef.scala:650-692`). Posting it to the boundary instead left it
  /// waiting on a thread-pool system that nothing drives (#1748, #2395).
  /// The path comes first, as Pekko makes the empty reference before it tells
  /// it anything, so a malformed element fails the receiver of an `Identify`
  /// too. An `Identify` that this program told is answered all the same (#3040).
  fn post_unresolved(
    &self,
    anchor_path: &ActorPath,
    elements: &[SelectionPathElement],
    message: UntakenMessage<SystemOf<'_>>,
    sender: ActorRef,
    walk: SelectionWalk,
  ) -> Result<(), InvalidSelectionElementError> {
    let path = build_empty_path(anchor_path, elements, walk.received);
    if let (true, Err(error)) = (walk.received, &path) {
      return Err(error.clone());
    }
    if let Some(identify) = message.downcast_ref::<Identify>() {
      DeadLettersShared::reply_identity(identify, &sender, &self.inner.carrier);
    } else if let Some(tables) = self.inner.gate.system_tables() {
      let path = path?;
      message.give_to(|message| tables.route_unresolved_selection(path, message, sender));
    }
    Ok(())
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
