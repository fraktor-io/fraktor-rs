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

//! The registration of a channel at its selector.

use alloc::boxed::Box;

use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::ids::{ChannelKey, OperationId};
use fraktor_actor_port::io::requests::{CloseMode, Interest};
use fraktor_actor_port::io::IoSelector;

use super::channel_registry::Registry;
use super::registration_table::AndThen;
use crate::kernel::sync::Arc;

/// The registration of a channel at its selector, which the channel's actor has.
///
/// Mirrors `ChannelRegistration`. A registration that is dropped closes its channel at once, as
/// `TcpConnection.postStop` aborts a channel that is still open.
pub struct ChannelRegistration {
  key: ChannelKey,
  registry: Arc<Registry>,
}

impl ChannelRegistration {
  pub(super) const fn new(key: ChannelKey, registry: Arc<Registry>) -> Self {
    Self { key, registry }
  }

  /// The name of the channel at the host.
  #[must_use]
  pub const fn key(&self) -> ChannelKey {
    self.key
  }

  /// Asks for one notice when the channel is ready for `interest`. Does nothing when a notice is still to
  /// come.
  ///
  /// # Errors
  ///
  /// Returns why the host did not take the request, and [`Closed`](IoErrorKind::Closed) when the channel
  /// is closed. A host error closes the channel and releases the registration.
  pub fn enable_interest(&mut self, interest: Interest) -> Result<(), IoError> {
    let Ok(request) = self.registry.table.enable(self.key, interest) else {
      return Err(IoError::new(IoErrorKind::Closed, IoPhase::Register));
    };
    let Some(op) = request else {
      return Ok(());
    };
    self.set_interest(interest, Some(op))
  }

  /// Asks for no notice about `interest`. One that the host has sent already still comes, as in Pekko.
  ///
  /// # Errors
  ///
  /// Returns why the host did not take the request. A host error closes the channel and releases the
  /// registration.
  pub fn disable_interest(&mut self, interest: Interest) -> Result<(), IoError> {
    if self.registry.table.disable(self.key, interest) {
      self.set_interest(interest, None)
    } else {
      Ok(())
    }
  }

  /// Asks the host to look again whether the connect is finished, after a
  /// [`ConnectPending`](fraktor_actor_port::io::IoEvent::ConnectPending). The answer comes as after
  /// [`ChannelRegistry::connect`](super::ChannelRegistry::connect).
  ///
  /// # Errors
  ///
  /// As [`enable_interest`](Self::enable_interest).
  pub fn finish_connect(&self) -> Result<(), IoError> {
    self.request(IoPhase::Connect, |selector, op| selector.finish_connect(self.key, op))
  }

  /// Makes a request under a number of its own. A host that refuses it has closed the channel.
  pub(in super::super) fn request(
    &self,
    phase: IoPhase,
    ask: impl FnOnce(&dyn IoSelector, OperationId) -> Result<(), IoError>,
  ) -> Result<(), IoError> {
    let Some(op) = self.registry.table.request(self.key) else {
      return Err(IoError::new(IoErrorKind::Closed, phase));
    };
    ask(self.registry.selector.as_ref(), op).inspect_err(|_| drop(self.registry.table.vacate(self.key)))
  }

  /// Closes the channel, and runs `and_then` once it is closed.
  ///
  /// `and_then` may run on another thread, and runs at once when the channel is closed already. The first
  /// call decides about the `mode`, and what a later one wants to be run waits for the same close.
  pub fn cancel_and_close(&self, mode: CloseMode, and_then: impl FnOnce() + Send + 'static) {
    if let Some(and_then) = self.close(mode, Some(Box::new(and_then))) {
      and_then();
    }
  }

  fn set_interest(&self, interest: Interest, op: Option<OperationId>) -> Result<(), IoError> {
    self.registry.selector.set_interest(self.key, interest, op).inspect_err(|_| {
      drop(self.registry.table.vacate(self.key));
    })
  }

  /// Asks the host to close an open channel. Gives `and_then` back when there is nothing to ask for.
  fn close(&self, mode: CloseMode, mut and_then: Option<AndThen>) -> Option<AndThen> {
    if self.registry.table.begin_close(self.key, &mut and_then) {
      self.registry.selector.cancel_and_close(self.key, mode);
    }
    and_then
  }
}

impl Drop for ChannelRegistration {
  fn drop(&mut self) {
    drop(self.close(CloseMode::Abort, None));
  }
}
