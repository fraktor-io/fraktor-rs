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

//! Tag of the island around a builder (`TraversalBuilder.scala:478-481,1189-1194`).

/// Chooses the tag of the island that everything built so far runs in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IslandChoice;

impl IslandChoice {
  /// Returns the tag of a builder that has the tag `held` and is asked for an island with the tag `asked`
  /// (`makeIsland`, `TraversalBuilder.scala:605-609,1189-1194,1419-1425`). The first tag stays.
  #[must_use]
  pub fn first<T>(held: Option<T>, asked: T) -> T {
    held.unwrap_or(asked)
  }

  /// Returns the tag of a builder that has the tag `held` and gets other attributes (`setAttributes`,
  /// `TraversalBuilder.scala:478-481,856-859`).
  ///
  /// Asynchronous attributes ask for an island of stages, whose tag is `stages`. Others leave the tag as it is.
  #[must_use]
  pub fn with_attributes<T>(held: Option<T>, is_async: bool, stages: T) -> Option<T> {
    if is_async {
      Some(Self::first(held, stages))
    } else {
      held
    }
  }
}
