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

//! Pure rules for reading one element of an actor selection as a name.

#[cfg(test)]
#[path = "selection_element_verdict_test.rs"]
mod tests;

/// Whether an element of an actor selection names an actor.
///
/// An element is read as `name#uid`, the uid being optional. Mirrors the two
/// checks that throw in `ActorCell.splitNameAndUid` (`ActorCell.scala:399-403`)
/// and in the constructor of `ChildActorPath` (`ActorPath.scala:359-360`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SelectionElementVerdict {
  /// The element is a name, with or without a uid.
  Name,
  /// The text after the first `#` is no signed 32-bit number.
  InvalidUid,
  /// The name holds the path separator `/`.
  PathSeparator,
}

impl SelectionElementVerdict {
  /// Judges the element that a lookup among the children reads.
  ///
  /// The lookup compares the name with the names of the children, so a `/`
  /// only finds nobody (`Children.scala:230-243`). `uid_is_readable` is true
  /// for an element without a uid.
  #[must_use]
  pub const fn for_lookup(uid_is_readable: bool) -> Self {
    if uid_is_readable {
      Self::Name
    } else {
      Self::InvalidUid
    }
  }

  /// Judges an element of a received selection that becomes a part of the path
  /// of the empty reference.
  ///
  /// `ActorPath./` reads the uid before it makes the path that rejects the
  /// separator (`ActorPath.scala:367-370`), so a bad uid is reported first.
  #[must_use]
  pub const fn for_received_path(uid_is_readable: bool, has_separator: bool) -> Self {
    if !uid_is_readable {
      Self::InvalidUid
    } else if has_separator {
      Self::PathSeparator
    } else {
      Self::Name
    }
  }

  /// Judges an element of a selection that this program told itself, for the
  /// same path.
  ///
  /// `tell` has no way yet to return an error, so a uid that no lookup reads
  /// is left out unread and the message becomes a dead letter. Pekko throws
  /// out of `tell` here (#3040).
  #[must_use]
  pub const fn for_told_path(has_separator: bool) -> Self {
    if has_separator {
      Self::PathSeparator
    } else {
      Self::Name
    }
  }
}
