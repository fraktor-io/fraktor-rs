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

//! The wildcard element of a selection.

use alloc::string::String;
use core::fmt;

use crate::kernel::sync::Arc;
use crate::kernel::text::glob::GlobPattern;

/// A path element that selects every child whose name matches a pattern.
///
/// Mirrors `org.apache.pekko.actor.SelectChildPattern`
/// (`ActorSelection.scala:326-341`). Two patterns are equal when their texts
/// are, as the original is a case class of its text.
#[derive(Clone)]
pub struct SelectChildPattern {
  text: String,
  pattern: Arc<GlobPattern>,
}

impl SelectChildPattern {
  /// Creates the element for `pattern`, where `*` stands for any text and `?`
  /// for one character.
  pub fn new(pattern: impl Into<String>) -> Self {
    let text = pattern.into();
    let pattern = Arc::new(GlobPattern::new(&text));
    Self { text, pattern }
  }

  /// Returns the pattern as it was written.
  pub fn as_str(&self) -> &str {
    &self.text
  }

  /// Returns whether `name` matches the pattern.
  pub fn matches(&self, name: &str) -> bool {
    self.pattern.matches(name)
  }
}

impl PartialEq for SelectChildPattern {
  fn eq(&self, other: &Self) -> bool {
    self.text == other.text
  }
}

impl Eq for SelectChildPattern {}

impl fmt::Debug for SelectChildPattern {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_tuple("SelectChildPattern").field(&self.text).finish()
  }
}
