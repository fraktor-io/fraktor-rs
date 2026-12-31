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

//! A place at a selector for a socket that is not open yet.

use fraktor_actor_port::io::errors::{IoError, IoPhase};
use fraktor_actor_port::io::ids::ChannelKey;

use super::{Registration, SelectorCore};

/// A place at a selector for a socket that is not open yet. A drop gives it back.
///
/// A selector refuses before there is a socket, so a refused request reaches no address and no peer.
pub struct Reservation<'a> {
  core: &'a SelectorCore,
  key: ChannelKey,
  phase: IoPhase,
  is_used: bool,
}

impl<'a> Reservation<'a> {
  /// The place `key` at the selector of `core`, whose failures belong to `phase`.
  pub const fn new(core: &'a SelectorCore, key: ChannelKey, phase: IoPhase) -> Self {
    Self { core, key, phase, is_used: false }
  }

  /// Hands the socket to the thread. A selector that has ended since closes it.
  pub fn register(mut self, registration: Registration) -> Result<(), IoError> {
    self.is_used = true;
    self.core.register(self.key, self.phase, registration)
  }
}

impl Drop for Reservation<'_> {
  fn drop(&mut self) {
    if !self.is_used {
      self.core.release(self.key);
    }
  }
}
