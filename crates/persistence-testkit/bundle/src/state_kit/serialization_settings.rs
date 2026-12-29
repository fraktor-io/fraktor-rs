// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which serialization checks run (`DurableStateBehaviorTestKit.scala:54-96`).

/// Selects the values that a [`DurableStateBehaviorTestKit`](super::DurableStateBehaviorTestKit)
/// serializes and reads back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[expect(clippy::struct_excessive_bools, reason = "The four independent switches of Pekko's SerializationSettings")]
pub struct SerializationSettings {
  pub(super) enabled: bool,
  pub(super) verify_equality: bool,
  pub(super) verify_commands: bool,
  pub(super) verify_state: bool,
}

impl SerializationSettings {
  /// No check.
  pub const DISABLED: Self =
    Self { enabled: false, verify_equality: false, verify_commands: false, verify_state: false };
  /// Commands, replies and states have to survive the serialization. Their values are not compared.
  pub const ENABLED: Self = Self { enabled: true, verify_equality: false, verify_commands: true, verify_state: true };

  /// Switches all checks on or off.
  #[must_use]
  pub const fn with_enabled(mut self, value: bool) -> Self {
    self.enabled = value;
    self
  }

  /// Sets whether the value that was read back has to equal the original.
  #[must_use]
  pub const fn with_verify_equality(mut self, value: bool) -> Self {
    self.verify_equality = value;
    self
  }

  /// Sets whether commands and replies are checked.
  #[must_use]
  pub const fn with_verify_commands(mut self, value: bool) -> Self {
    self.verify_commands = value;
    self
  }

  /// Sets whether states are checked, the first time with the empty one.
  #[must_use]
  pub const fn with_verify_state(mut self, value: bool) -> Self {
    self.verify_state = value;
    self
  }
}
