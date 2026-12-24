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

//! The half of an event adapter that a journal asks after it has read.

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message, sync::Arc};

/// Turns what the journal stored back into events.
///
/// Mirrors `ReadEventAdapter` (`EventAdapter.scala`). What this method throws
/// in Pekko fails the replay (`AsyncWriteJournal.scala:175-193`), so it returns a
/// [`Result`] here.
pub trait ReadEventAdapter: Send + Sync + 'static {
  /// Returns the events that the actor gets for one stored `event`: none, one
  /// or several, in this order. `manifest` is the one
  /// [`WriteEventAdapter::manifest`] returned when the event was written.
  ///
  /// # Errors
  ///
  /// Returns the failure to end the replay with.
  ///
  /// [`WriteEventAdapter::manifest`]: super::WriteEventAdapter::manifest
  #[expect(clippy::wrong_self_convention, reason = "`fromJournal` is the name in Pekko, and the adapter does it")]
  fn from_journal(&self, event: &Message, manifest: &str) -> Result<Vec<Message>, ActorError>;
}

impl<A: ReadEventAdapter + ?Sized> ReadEventAdapter for Arc<A> {
  fn from_journal(&self, event: &Message, manifest: &str) -> Result<Vec<Message>, ActorError> {
    (**self).from_journal(event, manifest)
  }
}
