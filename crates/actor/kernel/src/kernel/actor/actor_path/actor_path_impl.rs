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

//! A path identifying an actor below the root of an actor system.

use super::ActorPath;
use alloc::format;
use alloc::string::String;
use alloc::string::ToString;
use alloc::vec;
use alloc::vec::Vec;
use core::cmp::Ordering;
use core::fmt;
use core::hash::Hash;
use core::hash::Hasher;
use core::iter;
use core::mem;

use crate::kernel::actor::actor_path::root_actor_path::RootActorPath;
use crate::kernel::actor::address::{ActorPathExtractor, AddressDisplay};
use crate::kernel::sync::Arc;
use fraktor_actor_domain::actor::actor_path::{ActorPathAddressDecision, ActorPathParts};
use fraktor_actor_domain::actor::{ActorPathUid, Address};

#[cfg(test)]
#[path = "actor_path_impl_test.rs"]
mod tests;

/// The special symbols that may appear inside an actor path element.
const VALID_SYMBOLS: &str = "-_.*$+:@&=,!~';";

pub(super) enum PathNode {
  Root(RootActorPath),
  Child { parent: ActorPath, name: String, uid: i32, depth: usize },
}

impl ActorPath {
  pub(crate) fn new(root: RootActorPath, elements: Vec<String>) -> Self {
    elements.into_iter().fold(Self::from_root(root), |parent, name| parent.child(name))
  }

  /// Returns the root path of an actor system, with no child elements.
  pub fn from_root(root: RootActorPath) -> Self {
    Self { node: Arc::new(PathNode::Root(root)) }
  }

  /// Returns the child path for a name the kernel made itself, which holds
  /// neither of the characters that [`with_child`](Self::with_child) refuses.
  pub(crate) fn child(&self, name: String) -> Self {
    self.child_with_uid(name, ActorPathUid::UNDEFINED.get())
  }

  fn child_with_uid(&self, name: String, uid: i32) -> Self {
    let depth = self.depth() + 1;
    Self { node: Arc::new(PathNode::Child { parent: self.clone(), name, uid, depth }) }
  }

  fn depth(&self) -> usize {
    match &*self.node {
      | PathNode::Root(_) => 0,
      | PathNode::Child { depth, .. } => *depth,
    }
  }

  /// Returns the parent path and the last element name, or `None` for a root
  /// path, borrowing both from this path.
  pub(crate) fn parent_and_name(&self) -> Option<(&ActorPath, &str)> {
    match &*self.node {
      | PathNode::Root(_) => None,
      | PathNode::Child { parent, name, .. } => Some((parent, name.as_str())),
    }
  }

  /// Returns the element names from the last one towards the root.
  fn names_from_leaf(&self) -> impl Iterator<Item = &str> {
    let mut current = self;
    iter::from_fn(move || {
      let (parent, name) = current.parent_and_name()?;
      current = parent;
      Some(name)
    })
  }

  /// Returns the element names from the root to this path, borrowed.
  pub(crate) fn names_from_root(&self) -> Vec<&str> {
    let mut names: Vec<&str> = self.names_from_leaf().collect();
    names.reverse();
    names
  }

  /// Returns the element names from the root to this path.
  fn element_names(&self) -> Vec<String> {
    self.names_from_root().into_iter().map(ToString::to_string).collect()
  }

  /// Returns the root path this path descends from.
  fn root_path(&self) -> &ActorPath {
    let mut current = self;
    while let Some((parent, _)) = current.parent_and_name() {
      current = parent;
    }
    current
  }

  /// Takes the parent out of this path's node when this handle is the only
  /// one left and the parent is not a root, leaving `root` in its place.
  fn detach_parent(&mut self, root: &ActorPath) -> Option<ActorPath> {
    match Arc::get_mut(&mut self.node) {
      | Some(PathNode::Child { parent, .. }) if !parent.is_root() => Some(mem::replace(parent, root.clone())),
      | _ => None,
    }
  }

  /// Parses an actor path, returning `None` when the string is malformed.
  pub fn from_string(s: &str) -> Option<Self> {
    let (address, elements) = ActorPathExtractor::try_apply(s)?;
    let mut path = Self::from_root(RootActorPath::new(address));
    for element in elements {
      if element.is_empty() {
        continue;
      }
      let (name, uid) = match element.split_once('#') {
        | None => (element.as_str(), ActorPathUid::UNDEFINED),
        | Some((name, raw_uid)) => (name, ActorPathUid::parse(raw_uid)?),
      };
      path = path.child_with_uid(name.to_string(), uid.get());
    }
    Some(path)
  }

  /// Returns the path with the names and the uid of this one below `root`.
  pub(crate) fn below(&self, root: &ActorPath) -> Self {
    let mut names = self.names_from_root().into_iter().peekable();
    let mut path = root.clone();
    while let Some(name) = names.next() {
      let uid = if names.peek().is_none() { self.uid() } else { ActorPathUid::UNDEFINED.get() };
      path = path.child_with_uid(name.to_string(), uid);
    }
    path
  }

  /// Returns whether `element` is a legal path element.
  ///
  /// Mirrors `ActorPath.isValidPathElement`, the non-failing form of
  /// [`Self::validate_path_element`].
  #[must_use]
  pub fn is_valid_path_element(element: &str) -> bool {
    matches!(find_invalid_path_element_char_position(element), PathCode::Valid)
  }

  /// Validates a path element and returns an error message when it is illegal.
  ///
  /// # Errors
  ///
  /// Returns the message when `element` is empty, starts with `$`, or contains
  /// a character that a path element does not allow, such as a `%` without two
  /// hexadecimal digits after it.
  pub fn validate_path_element(element: &str) -> Result<(), String> {
    match find_invalid_path_element_char_position(element) {
      | PathCode::Valid => Ok(()),
      | PathCode::Empty => Err("Actor path element must not be empty ".to_string()),
      | PathCode::Invalid(position, illegal) => Err(format!(
        "Invalid actor path element [{}], illegal character [{}] at position: {}. \
                     Actor paths MUST: not start with `$`, include only ASCII letters and can \
                     only contain these special characters: {}.",
        element, illegal, position, VALID_SYMBOLS
      )),
    }
  }

  /// Validates a path element in the context of a full path, and
  /// returns an error message when it is illegal.
  ///
  /// Mirrors the two-argument `ActorPath.validatePathElement`, which
  /// `Deployer.deploy` calls with the deployment's path: the message
  /// names the full path after the element. The empty message keeps
  /// the original's trailing space before the path part.
  ///
  /// # Errors
  ///
  /// Returns the message, which names `full_path`, when `element` is empty,
  /// starts with `$`, or contains a character that a path element does not
  /// allow, such as a `%` without two hexadecimal digits after it.
  pub fn validate_path_element_in_path(element: &str, full_path: &str) -> Result<(), String> {
    match find_invalid_path_element_char_position(element) {
      | PathCode::Valid => Ok(()),
      | PathCode::Empty => Err(format!("Actor path element must not be empty  (in path [{}])", full_path)),
      | PathCode::Invalid(position, illegal) => Err(format!(
        "Invalid actor path element [{}] (in path [{}]), illegal character [{}] at position: {}. \
                     Actor paths MUST: not start with `$`, include only ASCII letters and can \
                     only contain these special characters: {}.",
        element, full_path, illegal, position, VALID_SYMBOLS
      )),
    }
  }

  /// Returns the child path with `child` appended.
  ///
  /// # Panics
  ///
  /// Panics when `child` contains the path separator `/` or the fragment
  /// separator `#`.
  pub fn with_child(&self, child: &str) -> Self {
    assert!(!child.contains('/'), "/ is a path separator and is not legal in ActorPath names: [{}]", child);
    assert!(!child.contains('#'), "# is a fragment separator and is not legal in ActorPath names: [{}]", child);
    self.child(child.to_string())
  }

  /// Returns the root of this path.
  pub fn root(&self) -> &RootActorPath {
    let mut node = &*self.node;
    loop {
      match node {
        | PathNode::Root(root) => return root,
        | PathNode::Child { parent, .. } => node = &*parent.node,
      }
    }
  }

  /// Returns whether this is the root path of a system, with no element.
  pub(crate) fn is_root(&self) -> bool {
    self.parent_and_name().is_none()
  }

  /// Returns the names from the root to this path.
  pub fn elements(&self) -> Vec<String> {
    if self.is_root() {
      vec![String::new()]
    } else {
      self.element_names()
    }
  }

  /// Returns the name of the last path element, or the root name when the
  /// path has no elements.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorPath.name`, which a test compares
  /// with the name an actor was created under.
  pub fn name(&self) -> &str {
    match self.parent_and_name() {
      | Some((_, name)) => name,
      | None => self.root().name(),
    }
  }

  /// Returns the path without its last element, or this path when it has no
  /// element.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorPath.parent`.
  pub fn parent(&self) -> Self {
    match self.parent_and_name() {
      | Some((parent, _)) => parent.clone(),
      | None => self.clone(),
    }
  }

  /// Compares this path with `other` as Pekko's `ActorPath.compareTo` does.
  ///
  /// The names are compared from the last element towards the root, as
  /// Java strings. When every compared name is equal, the path that reaches
  /// its root first orders after the other, and two roots compare by their
  /// text (the address followed by the root name). This is the order of a
  /// `TreeSet[ActorPath]`, which is not the order of the rendered paths.
  ///
  /// The order is not an [`Ord`]: two paths whose roots render the same
  /// text compare equal without being equal.
  pub fn compare_to(&self, other: &ActorPath) -> Ordering {
    let mut left = self.names_from_leaf();
    let mut right = other.names_from_leaf();
    loop {
      match (left.next(), right.next()) {
        | (Some(left), Some(right)) => match left.encode_utf16().cmp(right.encode_utf16()) {
          | Ordering::Equal => {},
          | unequal => return unequal,
        },
        | (None, Some(_)) => return Ordering::Greater,
        | (Some(_), None) => return Ordering::Less,
        | (None, None) => {
          let left = format!("{}{}", AddressDisplay::new(self.root().address()), self.root().name());
          let right = format!("{}{}", AddressDisplay::new(other.root().address()), other.root().name());
          return left.encode_utf16().cmp(right.encode_utf16());
        },
      }
    }
  }

  /// Orders this path against `other` for a sorted table. Two paths are equal in
  /// this order exactly when they are equal, which [`compare_to`](Self::compare_to)
  /// does not promise, and it allocates nothing.
  pub(crate) fn identity_cmp(&self, other: &ActorPath) -> Ordering {
    if Arc::ptr_eq(&self.node, &other.node) {
      return Ordering::Equal;
    }
    self.names_from_leaf().cmp(other.names_from_leaf()).then_with(|| {
      let (mine, theirs) = (self.root(), other.root());
      let (address, other_address) = (mine.address(), theirs.address());
      (address.system(), address.host(), address.port(), address.protocol(), mine.name()).cmp(&(
        other_address.system(),
        other_address.host(),
        other_address.port(),
        other_address.protocol(),
        theirs.name(),
      ))
    })
  }

  /// Returns the path elements joined as `/a/b`, or `/` for the root.
  pub fn to_string_without_address(&self) -> String {
    format!("/{}", self.element_names().join("/"))
  }

  /// Returns the UID carried by the last element of this path, or `0`
  /// (`ActorPathUid::UNDEFINED`) for the root path or elements without a UID.
  pub(crate) fn uid(&self) -> i32 {
    match &*self.node {
      | PathNode::Root(_) => ActorPathUid::UNDEFINED.get(),
      | PathNode::Child { uid, .. } => *uid,
    }
  }

  /// Returns the full string representation including `#<uid>` when the UID is
  /// defined (non-zero).
  ///
  /// Mirrors `org.apache.pekko.actor.ActorPath.toSerializationFormat`.
  pub fn to_serialization_format(&self) -> String {
    let uid = self.uid();
    if uid == ActorPathUid::UNDEFINED.get() {
      self.to_string()
    } else {
      format!("{self}#{uid}")
    }
  }

  /// Returns the path of the reference that ignores its messages.
  ///
  /// Mirrors `IgnoreActorRef.path` (`ActorRef.scala:513-518`).
  pub(crate) fn of_ignore_ref() -> Self {
    let ignore = ActorPathParts::ignore();
    Self::from_root(RootActorPath::new(Address::new(ignore.protocol, ignore.system))).child(ignore.name.to_string())
  }

  fn parts(&self) -> ActorPathParts<'_> {
    let root = self.root();
    let address = root.address();
    ActorPathParts {
      depth: self.depth(),
      name: self.name(),
      root_name: root.name(),
      protocol: address.protocol(),
      system: address.system(),
      host: address.host(),
      port: address.port(),
    }
  }

  /// Returns this path with `uid` at its last element. A root path has no
  /// uid and stays as it is.
  ///
  /// Mirrors `ActorPath.withUid`.
  #[must_use]
  pub fn with_uid(&self, uid: i32) -> Self {
    match self.parent_and_name() {
      | Some((parent, name)) if uid != self.uid() => parent.child_with_uid(name.to_string(), uid),
      | _ => self.clone(),
    }
  }

  /// Returns the full string representation including `#<uid>` when the UID is
  /// defined (non-zero), with `address` in place of an address without a host.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorPath.toSerializationFormatWithAddress`
  /// (`ActorPath.scala:285, 333, 426-436`). The path of the reference that
  /// ignores its messages keeps its address.
  #[must_use]
  pub fn to_serialization_format_with_address(&self, address: &Address) -> String {
    let base = self.to_string_with_address(address);
    match self.uid() {
      | uid if uid == ActorPathUid::UNDEFINED.get() => base,
      | uid => format!("{base}#{uid}"),
    }
  }

  /// Returns this path, replacing the address with `address` unless the
  /// path already carries a host or is the one of the reference that ignores
  /// its messages (`ActorPath.scala:415-424`).
  pub fn to_string_with_address(&self, address: &Address) -> String {
    match self.parts().address_decision() {
      | ActorPathAddressDecision::KeepOwnAddress => self.to_string(),
      | ActorPathAddressDecision::ReplaceAddress => {
        format!("{}{}{}", AddressDisplay::new(address), self.root().name(), self.element_names().join("/"))
      },
    }
  }
}

impl fmt::Display for ActorPath {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let root = self.root();
    write!(formatter, "{}{}", AddressDisplay::new(root.address()), root.name())?;
    for (index, name) in self.names_from_root().into_iter().enumerate() {
      if index > 0 {
        formatter.write_str("/")?;
      }
      formatter.write_str(name)?;
    }
    Ok(())
  }
}

impl fmt::Debug for ActorPath {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("ActorPath").field("root", self.root()).field("elements", &self.element_names()).finish()
  }
}

impl PartialEq for ActorPath {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.node, &other.node)
      || (self.depth() == other.depth()
        && self.names_from_leaf().eq(other.names_from_leaf())
        && self.root() == other.root())
  }
}

impl Eq for ActorPath {}

impl Hash for ActorPath {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.root().hash(state);
    self.depth().hash(state);
    for name in self.names_from_root() {
      name.hash(state);
    }
  }
}

/// Frees the ancestors that only this path still holds one after another,
/// instead of letting each node's drop free its parent's, so that dropping a
/// deep path uses a fixed amount of stack. An ancestor that another path
/// still holds stays as it is.
impl Drop for ActorPath {
  fn drop(&mut self) {
    // Most paths are clones, and the node outlives them. The count is read
    // first, because `get_mut` writes to it.
    if Arc::strong_count(&self.node) > 1 {
      return;
    }
    if !matches!(Arc::get_mut(&mut self.node), Some(PathNode::Child { parent, .. }) if !parent.is_root()) {
      return;
    }
    let root = self.root_path().clone();
    let mut next = self.detach_parent(&root);
    while let Some(mut ancestor) = next {
      next = ancestor.detach_parent(&root);
    }
  }
}

enum PathCode {
  Valid,
  Empty,
  Invalid(usize, char),
}

fn find_invalid_path_element_char_position(s: &str) -> PathCode {
  if s.is_empty() {
    return PathCode::Empty;
  }
  let chars: Vec<char> = s.chars().collect();
  if chars[0] == '$' {
    return PathCode::Invalid(0, '$');
  }
  let mut position = 0;
  while position < chars.len() {
    let c = chars[position];
    if is_valid_char(c) {
      position += 1;
    } else if c == '%'
      && position + 2 < chars.len()
      && is_hex_char(chars[position + 1])
      && is_hex_char(chars[position + 2])
    {
      position += 3;
    } else {
      return PathCode::Invalid(position, c);
    }
  }
  PathCode::Valid
}

fn is_valid_char(c: char) -> bool {
  c.is_ascii_alphanumeric() || VALID_SYMBOLS.contains(c)
}

fn is_hex_char(c: char) -> bool {
  c.is_ascii_hexdigit()
}
