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

//! The key of the actor that created another one.

/// The key, identifier and generation, of the actor that created an actor,
/// recorded once when that actor is installed.
///
/// Mirrors the `parent` a Pekko `ActorCell` is constructed with
/// (`ActorRef.scala:387`): it never changes, and it stays readable through
/// the reference after the actor stopped.
pub(crate) struct CreatorKey {
  key: spin::Once<(u64, u32)>,
}

impl CreatorKey {
  /// Returns a key with nothing recorded yet.
  pub(crate) const fn new() -> Self {
    Self { key: spin::Once::new() }
  }

  /// Records `key`, unless a key is already recorded.
  pub(crate) fn record(&self, key: (u64, u32)) {
    self.key.call_once(|| key);
  }

  /// Returns the recorded key.
  pub(crate) fn get(&self) -> Option<(u64, u32)> {
    self.key.get().copied()
  }
}
