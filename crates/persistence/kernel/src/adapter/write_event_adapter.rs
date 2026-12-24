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

//! The half of an event adapter that a journal asks before it writes.

use alloc::string::String;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message, sync::Arc};

/// Turns an event into what the journal stores.
///
/// Mirrors `WriteEventAdapter` (`EventAdapter.scala`). Pekko's journal catches
/// what these methods throw and rejects the write
/// (`AsyncWriteJournal.scala:247-262`), so both return a [`Result`] here.
pub trait WriteEventAdapter: Send + Sync + 'static {
  /// Returns the manifest that [`ReadEventAdapter::from_journal`] receives when
  /// the event is read back. An adapter that needs none returns an empty one.
  ///
  /// `event` is the event as the actor persisted it, not the adapted one.
  ///
  /// # Errors
  ///
  /// Returns the failure to reject the write with.
  ///
  /// [`ReadEventAdapter::from_journal`]: super::ReadEventAdapter::from_journal
  fn manifest(&self, event: &Message) -> Result<String, ActorError>;

  /// Returns the event to store in place of `event`. The journal keeps one
  /// event for each event that was persisted.
  ///
  /// # Errors
  ///
  /// Returns the failure to reject the write with.
  fn to_journal(&self, event: &Message) -> Result<Message, ActorError>;
}

impl<A: WriteEventAdapter + ?Sized> WriteEventAdapter for Arc<A> {
  fn manifest(&self, event: &Message) -> Result<String, ActorError> {
    (**self).manifest(event)
  }

  fn to_journal(&self, event: &Message) -> Result<Message, ActorError> {
    (**self).to_journal(event)
  }
}
