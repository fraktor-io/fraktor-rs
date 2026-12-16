// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The props of a typed actor.

use alloc::{string::String, vec::Vec};

use crate::props::{ActorTags, DispatcherSelector, MailboxSelector, PropsEntry, PropsEntryKind, PropsLookup};

/// The choices about the deployment of a typed actor.
///
/// Mirrors `org.apache.pekko.actor.typed.Props` (`Props.scala:26-145`).
/// Configuration nodes are stored in a head-first chain terminated by an empty
/// sequence (`EmptyProps`): each `with_*` call prepends a node, and for each
/// kind of setting (such as [`DispatcherSelector`] or [`MailboxSelector`]) the
/// first occurrence wins.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Props {
  entries: Vec<PropsEntry>,
  tags: Vec<ActorTags>,
}

impl Props {
  /// Returns props that choose nothing, so every choice is the default.
  ///
  /// Mirrors `Props.empty` (`EmptyProps`).
  #[must_use]
  pub fn empty() -> Self {
    Self::default()
  }

  /// Returns `true` when this props chain has no configuration nodes
  /// (`EmptyProps`).
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.entries.is_empty() && self.tags.is_empty()
  }

  /// Returns the number of configuration nodes in this chain.
  #[must_use]
  pub fn len(&self) -> usize {
    self.entries.len() + self.tags.len()
  }

  /// Returns the head-first slice of configuration nodes in this chain.
  #[must_use]
  pub fn entries(&self) -> &[PropsEntry] {
    &self.entries
  }

  fn prepend(mut self, entry: PropsEntry) -> Self {
    self.entries.insert(0, entry);
    self
  }

  /// Prepends `selector` to this props chain.
  ///
  /// Generalizes `Props.withDispatcherDefault`,
  /// `Props.withDispatcherFromConfig`, and `Props.withDispatcherSameAsParent`.
  #[must_use]
  pub fn with_dispatcher(self, selector: DispatcherSelector) -> Self {
    self.prepend(PropsEntry::Dispatcher(selector))
  }

  /// Prepends a selection of the `ActorSystem` default executor.
  ///
  /// Mirrors `Props.withDispatcherDefault`.
  #[must_use]
  pub fn with_dispatcher_default(self) -> Self {
    self.with_dispatcher(DispatcherSelector::default_dispatcher())
  }

  /// Prepends a selection of the executor configured at `path`.
  ///
  /// Mirrors `Props.withDispatcherFromConfig(path)`.
  #[must_use]
  pub fn with_dispatcher_from_config(self, path: impl Into<String>) -> Self {
    self.with_dispatcher(DispatcherSelector::from_config(path))
  }

  /// Prepends a selection of the same executor as the parent actor.
  ///
  /// Mirrors `Props.withDispatcherSameAsParent`.
  #[must_use]
  pub fn with_dispatcher_same_as_parent(self) -> Self {
    self.with_dispatcher(DispatcherSelector::same_as_parent())
  }

  /// Prepends the mailbox chosen by `selector` to this props chain.
  ///
  /// Generalizes `Props.withMailboxFromConfig(path)`, which is
  /// `with_mailbox(MailboxSelector::from_config(path))`.
  #[must_use]
  pub fn with_mailbox(self, selector: MailboxSelector) -> Self {
    self.prepend(PropsEntry::Mailbox(selector))
  }

  /// Prepends the mailbox configured under `path` to this props chain.
  ///
  /// Mirrors `Props.withMailboxFromConfig(path)`.
  #[must_use]
  pub fn with_mailbox_from_config(self, path: impl Into<String>) -> Self {
    self.with_mailbox(MailboxSelector::from_config(path))
  }

  /// Prepends `tags` to this props chain.
  ///
  /// Mirrors prepending an [`ActorTags`] node onto a `Props` chain.
  #[must_use]
  pub fn with_tags(mut self, tags: ActorTags) -> Self {
    self.tags.insert(0, tags);
    self
  }

  fn kinds(&self) -> Vec<PropsEntryKind> {
    self.entries.iter().map(PropsEntry::kind).collect()
  }

  /// Returns the first [`DispatcherSelector`] in the chain, or `None` when
  /// none was configured.
  ///
  /// Mirrors `Props.firstOrElse[DispatcherSelector]`.
  #[must_use]
  pub fn first_dispatcher(&self) -> Option<&DispatcherSelector> {
    let kinds = self.kinds();
    let idx = PropsLookup::first_index_of(&kinds, PropsEntryKind::Dispatcher)?;
    match &self.entries[idx] {
      | PropsEntry::Dispatcher(selector) => Some(selector),
      | PropsEntry::Mailbox(_) => None,
    }
  }

  /// Returns the first [`DispatcherSelector`] in the chain, or
  /// [`DispatcherSelector::Default`] when none was configured.
  ///
  /// Mirrors `Props.firstOrElse[DispatcherSelector](DispatcherSelector.default())`.
  #[must_use]
  pub fn first_dispatcher_or_default(&self) -> DispatcherSelector {
    self.first_dispatcher().cloned().unwrap_or_else(DispatcherSelector::default_dispatcher)
  }

  /// Returns all [`DispatcherSelector`] nodes in head-to-tail order.
  ///
  /// Mirrors `Props.allOf[DispatcherSelector]`.
  #[must_use]
  pub fn all_dispatchers(&self) -> Vec<DispatcherSelector> {
    self
      .entries
      .iter()
      .filter_map(|entry| match entry {
        | PropsEntry::Dispatcher(selector) => Some(selector.clone()),
        | PropsEntry::Mailbox(_) => None,
      })
      .collect()
  }

  /// Returns a copy of these props with all [`DispatcherSelector`] nodes
  /// removed, preserving the order of remaining nodes.
  ///
  /// Mirrors `Props.filterNot[DispatcherSelector]`.
  #[must_use]
  pub fn without_dispatchers(&self) -> Self {
    let entries = self.entries.iter().filter(|entry| entry.kind() != PropsEntryKind::Dispatcher).cloned().collect();
    Self { entries, tags: self.tags.clone() }
  }

  /// Returns the first [`MailboxSelector`] in the chain, or `None` when none
  /// was configured.
  ///
  /// Mirrors `Props.firstOrElse[MailboxSelector]`.
  #[must_use]
  pub fn first_mailbox(&self) -> Option<&MailboxSelector> {
    let kinds = self.kinds();
    let idx = PropsLookup::first_index_of(&kinds, PropsEntryKind::Mailbox)?;
    match &self.entries[idx] {
      | PropsEntry::Mailbox(selector) => Some(selector),
      | PropsEntry::Dispatcher(_) => None,
    }
  }

  /// Returns the chosen mailbox, or `None` when the default is kept.
  #[must_use]
  pub fn mailbox(&self) -> Option<&MailboxSelector> {
    self.first_mailbox()
  }

  /// Returns all [`MailboxSelector`] nodes in head-to-tail order.
  ///
  /// Mirrors `Props.allOf[MailboxSelector]`.
  #[must_use]
  pub fn all_mailboxes(&self) -> Vec<MailboxSelector> {
    self
      .entries
      .iter()
      .filter_map(|entry| match entry {
        | PropsEntry::Mailbox(selector) => Some(selector.clone()),
        | PropsEntry::Dispatcher(_) => None,
      })
      .collect()
  }

  /// Returns a copy of these props with all [`MailboxSelector`] nodes removed,
  /// preserving the order of remaining nodes.
  ///
  /// Mirrors `Props.filterNot[MailboxSelector]`.
  #[must_use]
  pub fn without_mailboxes(&self) -> Self {
    let entries = self.entries.iter().filter(|entry| entry.kind() != PropsEntryKind::Mailbox).cloned().collect();
    Self { entries, tags: self.tags.clone() }
  }

  /// Returns the first [`ActorTags`] node in the chain, or `None` when none
  /// was configured.
  ///
  /// Mirrors `Props.firstOrElse[ActorTags]`.
  #[must_use]
  pub fn first_tags(&self) -> Option<&ActorTags> {
    self.tags.first()
  }

  /// Returns all [`ActorTags`] nodes in head-to-tail order.
  ///
  /// Mirrors `Props.allOf[ActorTags]`.
  #[must_use]
  pub fn all_tags(&self) -> Vec<ActorTags> {
    self.tags.clone()
  }

  /// Returns a copy of these props with all [`ActorTags`] nodes removed,
  /// preserving the order of remaining nodes.
  ///
  /// Mirrors `Props.filterNot[ActorTags]`.
  #[must_use]
  pub fn without_tags(&self) -> Self {
    Self { entries: self.entries.clone(), tags: Vec::new() }
  }
}

impl From<ActorTags> for Props {
  fn from(tags: ActorTags) -> Self {
    Self::empty().with_tags(tags)
  }
}

impl From<DispatcherSelector> for Props {
  fn from(selector: DispatcherSelector) -> Self {
    Self::empty().with_dispatcher(selector)
  }
}

impl From<MailboxSelector> for Props {
  fn from(selector: MailboxSelector) -> Self {
    Self::empty().with_mailbox(selector)
  }
}
