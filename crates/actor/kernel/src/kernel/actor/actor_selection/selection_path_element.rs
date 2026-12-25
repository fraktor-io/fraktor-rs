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

//! One element of the path of a selection.

use alloc::string::String;
use core::fmt;

use super::SelectChildPattern;

/// One compiled path element in an [`ActorSelection`](super::ActorSelection).
///
/// Mirrors `org.apache.pekko.actor.SelectionPathElement` and its three
/// subclasses (`ActorSelection.scala:312-349`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SelectionPathElement {
  /// Steps to the parent (Pekko's `SelectParent`).
  Parent,
  /// Selects the child of this name (Pekko's `SelectChildName`).
  ChildName(String),
  /// Selects the children whose names match (Pekko's `SelectChildPattern`).
  ChildPattern(SelectChildPattern),
}

impl SelectionPathElement {
  /// Returns the element for `text` as a selection reads it.
  ///
  /// Text with `?` or `*` is a pattern, `..` is the parent, and any other text
  /// is a name (`ActorSelection.scala:189-195`).
  pub fn parse(text: impl Into<String>) -> Self {
    let text = text.into();
    if text.contains('?') || text.contains('*') {
      Self::ChildPattern(SelectChildPattern::new(text))
    } else if text == ".." {
      Self::Parent
    } else {
      Self::ChildName(text)
    }
  }

  /// Returns the element as it is written in a path.
  pub fn as_str(&self) -> &str {
    match self {
      | Self::Parent => "..",
      | Self::ChildName(name) => name.as_str(),
      | Self::ChildPattern(pattern) => pattern.as_str(),
    }
  }
}

impl fmt::Display for SelectionPathElement {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.as_str())
  }
}
