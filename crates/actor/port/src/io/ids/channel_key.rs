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

//! The name of a registered socket.

use super::SelectorId;

/// The name of a registered socket.
///
/// A slot is used again once its socket is closed. The generation tells the registrations of one slot
/// apart, so an event that comes too late reaches no other socket.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChannelKey {
  selector: SelectorId,
  slot: usize,
  generation: u64,
}

impl ChannelKey {
  /// Names the registration `generation` of `slot` at `selector`.
  #[must_use]
  pub const fn new(selector: SelectorId, slot: usize, generation: u64) -> Self {
    Self { selector, slot, generation }
  }

  /// The selector that owns the socket.
  #[must_use]
  pub const fn selector(self) -> SelectorId {
    self.selector
  }

  /// The place of the registration at its selector.
  #[must_use]
  pub const fn slot(self) -> usize {
    self.slot
  }

  /// Which registration of the slot this is.
  #[must_use]
  pub const fn generation(self) -> u64 {
    self.generation
  }
}
