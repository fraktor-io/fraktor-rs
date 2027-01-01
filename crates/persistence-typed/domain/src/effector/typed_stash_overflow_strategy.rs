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

//! Typed persistence stash policy (EventSourcedSettings.scala:55-61).

use super::UnknownTypedStashStrategy;

#[cfg(test)]
#[path = "typed_stash_overflow_strategy_test.rs"]
mod tests;

/// Policy shared by typed persistent actors when a command cannot be stashed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TypedStashOverflowStrategy {
  /// Warn and publish the dropped command on the event stream.
  #[default]
  Drop,
  /// Fail the actor with a stash overflow error.
  Fail,
}

impl TypedStashOverflowStrategy {
  /// Parses the case-insensitive value of `stash-overflow-strategy`.
  ///
  /// # Errors
  ///
  /// Returns the unknown value if it names neither `drop` nor `fail`.
  pub fn parse_config_str(value: &str) -> Result<Self, UnknownTypedStashStrategy<'_>> {
    if value.eq_ignore_ascii_case("drop") {
      Ok(Self::Drop)
    } else if value.eq_ignore_ascii_case("fail") {
      Ok(Self::Fail)
    } else {
      Err(UnknownTypedStashStrategy(value))
    }
  }

  /// Returns whether the actor fails when its stash is full.
  #[must_use]
  pub const fn stops_actor(self) -> bool {
    matches!(self, Self::Fail)
  }
}
