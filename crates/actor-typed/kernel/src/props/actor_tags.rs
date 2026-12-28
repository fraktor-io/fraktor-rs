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

//! Logical grouping tags attached to a typed actor's props.

use alloc::{collections::BTreeSet, string::String};

/// Logical tags attached to a typed actor.
///
/// Mirrors `org.apache.pekko.actor.typed.ActorTags` (`Props.scala:244-282`)
/// and `ActorTagsImpl` (`PropsImpl.scala:67-76`). An `ActorTags` value is also
/// [`Props`](crate::props::Props), through `From`, as Pekko's `ActorTags`
/// extends `Props`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ActorTags {
  tags: BTreeSet<String>,
}

impl ActorTags {
  /// Returns an empty set of actor tags.
  ///
  /// Mirrors `ActorTagsImpl.empty`.
  #[must_use]
  pub fn empty() -> Self {
    Self::default()
  }

  /// Creates actor tags containing a single `tag`.
  ///
  /// Mirrors `ActorTags.create(tag)` and `ActorTags(tag)`.
  #[must_use]
  pub fn create(tag: impl Into<String>) -> Self {
    let mut tags = BTreeSet::new();
    tags.insert(tag.into());
    Self { tags }
  }

  /// Creates actor tags from an explicit set of tags.
  ///
  /// Mirrors `ActorTags(tags: Set[String])`.
  #[must_use]
  pub fn new(tags: BTreeSet<String>) -> Self {
    Self { tags }
  }

  /// Creates actor tags from an iterator of tag strings.
  #[must_use]
  pub fn from_tags<I, S>(iter: I) -> Self
  where
    I: IntoIterator<Item = S>,
    S: Into<String>,
  {
    Self { tags: iter.into_iter().map(Into::into).collect() }
  }

  /// Returns the set of tags defined for the actor.
  ///
  /// Mirrors `ActorTags.tags`.
  #[must_use]
  pub fn tags(&self) -> &BTreeSet<String> {
    &self.tags
  }

  /// Returns `true` when no tags are defined.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.tags.is_empty()
  }
}
