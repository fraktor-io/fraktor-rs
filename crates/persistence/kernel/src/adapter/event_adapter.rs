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

//! An event adapter as a journal has it, whichever halves its author wrote.

use alloc::{boxed::Box, string::String, vec, vec::Vec};
use core::{any::type_name, fmt, mem};

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError, drop_one_by_one::DropOneByOne, message::Message, sync::Arc,
};

use super::{ReadEventAdapter, WriteEventAdapter};

/// Both directions of the adaptation between an actor's events and the ones
/// the journal stores.
///
/// Mirrors `EventAdapter` (`EventAdapter.scala`) together with the adapters
/// Pekko builds around a class that implements one direction only
/// (`NoopReadEventAdapter`, `NoopWriteEventAdapter`). Clones share the adapter.
#[derive(Clone)]
pub struct EventAdapter {
  name: &'static str,
  write: Option<Arc<dyn WriteEventAdapter>>,
  /// The adapters that read one stored event, one after the other. `None`
  /// passes the event on as it is.
  read: DropOneByOne<Vec<Option<Arc<dyn ReadEventAdapter>>>>,
}

impl EventAdapter {
  /// Uses `adapter` in both directions.
  pub fn new<A: WriteEventAdapter + ReadEventAdapter>(adapter: A) -> Self {
    let adapter = Arc::new(adapter);
    Self {
      name: type_name::<A>(),
      write: Some(erase_write(Arc::clone(&adapter))),
      read: DropOneByOne(vec![Some(erase_read(adapter))]),
    }
  }

  /// Uses `adapter` for reading and stores events as they are.
  pub fn read_only(adapter: impl ReadEventAdapter) -> Self {
    Self { name: "NoopWriteEventAdapter", write: None, read: DropOneByOne(vec![Some(erase_read(adapter))]) }
  }

  /// Uses `adapter` for writing and passes on what was read as it is.
  pub fn write_only(adapter: impl WriteEventAdapter) -> Self {
    Self { name: "NoopReadEventAdapter", write: Some(erase_write(adapter)), read: DropOneByOne(vec![None]) }
  }

  /// The adapter of an event type that none is bound to: it changes nothing.
  #[must_use]
  pub fn identity() -> Self {
    Self { name: "IdentityEventAdapter", write: None, read: DropOneByOne(vec![None]) }
  }

  /// Reads with each of `adapters` and stores events as they are, as Pekko's
  /// `NoopWriteEventAdapter(CombinedReadEventAdapter(adapters))` does.
  pub(super) fn combined_read<'a>(adapters: impl Iterator<Item = &'a Self>) -> Self {
    let read = adapters.flat_map(|adapter| adapter.read.iter().cloned()).collect();
    Self { name: "NoopWriteEventAdapter", write: None, read: DropOneByOne(read) }
  }

  /// Returns whether an adapter changes events on their way to the journal.
  pub(crate) const fn writes(&self) -> bool {
    self.write.is_some()
  }

  /// Returns the manifest to store with `event`, which is empty when nothing
  /// adapts the event on its way to the journal.
  ///
  /// # Errors
  ///
  /// Returns the failure of the adapter.
  pub fn manifest(&self, event: &Message) -> Result<String, ActorError> {
    self.write.as_ref().map_or_else(|| Ok(String::new()), |write| write.manifest(event))
  }

  /// Returns the event to store for `event`.
  ///
  /// # Errors
  ///
  /// Returns the failure of the adapter.
  pub fn to_journal(&self, event: &Message) -> Result<Message, ActorError> {
    self.write.as_ref().map_or_else(|| Ok(event.clone()), |write| write.to_journal(event))
  }

  /// Identity and write-only adapters can pass the deserialized payload straight through.
  pub(crate) fn read_owned(&self, event: Message, manifest: &str) -> Result<impl Iterator<Item = Message>, ActorError> {
    let (single, multiple) = match self.read.as_slice() {
      | [None] => (Some(event), Vec::new()),
      | [Some(adapter)] => (None, adapter.from_journal(&event, manifest)?),
      | _ => (None, self.from_journal(&event, manifest)?),
    };
    Ok(single.into_iter().chain(multiple))
  }

  /// Returns the events that the actor gets for the stored `event`.
  ///
  /// # Errors
  ///
  /// Returns the first failure of an adapter.
  pub fn from_journal(&self, event: &Message, manifest: &str) -> Result<Vec<Message>, ActorError> {
    let mut events = DropOneByOne(Vec::new());
    for read in self.read.iter() {
      match read {
        | Some(read) => events.extend(read.from_journal(event, manifest)?),
        | None => events.push(event.clone()),
      }
    }
    Ok(mem::take(&mut events.0))
  }
}

impl Drop for EventAdapter {
  /// Drops the adapters of the user one by one. The drop of each may panic, and a journal drops the
  /// adapters of all event types together.
  fn drop(&mut self) {
    drop(DropOneByOne(self.write.take()));
    drop(mem::take(&mut self.read));
  }
}

impl fmt::Debug for EventAdapter {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.name)
  }
}

fn erase_write(adapter: impl WriteEventAdapter) -> Arc<dyn WriteEventAdapter> {
  Arc::from(Box::new(adapter) as Box<dyn WriteEventAdapter>)
}

fn erase_read(adapter: impl ReadEventAdapter) -> Arc<dyn ReadEventAdapter> {
  Arc::from(Box::new(adapter) as Box<dyn ReadEventAdapter>)
}
