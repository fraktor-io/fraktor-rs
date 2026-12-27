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

//! A journal whose writes and deletions end when the test says so.

use std::{
  collections::BTreeMap,
  future::{poll_fn, ready, Future, Ready},
  mem,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Poll, Waker},
};

use fraktor_actor_kernel::kernel::{message::Message, sync::Arc as KernelArc};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  journal::protocol::{AtomicWrite, PersistentEnvelope},
};
use fraktor_persistence_port::journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback, WriteResult};

type Boxed<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
type Deletion = Result<(), JournalError>;

/// A call of the journal: nobody has ended it, somebody waits for its end, or it has
/// ended.
enum Call<T> {
  Open(Option<Waker>),
  Ended(T),
}

struct Calls<T>(BTreeMap<String, Call<T>>);

impl<T> Calls<T> {
  const fn new() -> Self {
    Self(BTreeMap::new())
  }

  fn poll(&mut self, id: &str, waker: &Waker) -> Poll<T> {
    match self.0.remove(id) {
      | Some(Call::Ended(result)) => Poll::Ready(result),
      | _ => {
        self.0.insert(id.into(), Call::Open(Some(waker.clone())));
        Poll::Pending
      },
    }
  }

  /// Ends the call and returns who waits for it.
  fn end(&mut self, id: &str, result: T) -> Option<Waker> {
    match self.0.insert(id.into(), Call::Ended(result)) {
      | Some(Call::Open(waker)) => waker,
      | _ => None,
    }
  }
}

struct Store {
  written: Vec<Vec<JournalWriteBatch>>,
  writes: Calls<WriteResult>,
  deletions: Calls<Deletion>,
}

/// Each persistence id has one open write and one open deletion at most. Clones share
/// the journal, so a test can look at it from outside.
#[derive(Clone)]
pub struct ControlledJournal(Arc<Mutex<Store>>);

impl ControlledJournal {
  pub fn new() -> Self {
    Self(Arc::new(Mutex::new(Store { written: Vec::new(), writes: Calls::new(), deletions: Calls::new() })))
  }

  fn with<R>(&self, access: impl FnOnce(&mut Store) -> R) -> R {
    access(&mut self.0.lock().expect("the store"))
  }

  /// Ends the write of `persistence_id`, also one that has not begun yet.
  pub fn end_write(&self, persistence_id: &str, result: WriteResult) {
    if let Some(waker) = self.with(|store| store.writes.end(persistence_id, result)) {
      waker.wake();
    }
  }

  /// Ends the deletion for `persistence_id`, also one that has not begun yet.
  pub fn end_deletion(&self, persistence_id: &str, result: Deletion) {
    if let Some(waker) = self.with(|store| store.deletions.end(persistence_id, result)) {
      waker.wake();
    }
  }

  /// Returns the requests to write since the last call.
  pub fn take_written(&self) -> Vec<Vec<JournalWriteBatch>> {
    self.with(|store| mem::take(&mut store.written))
  }
}

impl JournalPort for ControlledJournal {
  type WriteFuture<'a> = Boxed<'a, WriteResult>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type DeleteFuture<'a> = Boxed<'a, Deletion>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let id = batches[0].persistence_id().to_owned();
    self.with(|store| store.written.push(batches));
    Box::pin(poll_fn(move |context| self.with(|store| store.writes.poll(&id, context.waker()))))
  }

  fn replay_messages<'a>(&'a self, _: &'a str, _: u64, _: u64, _: u64, _: RecoveryCallback) -> Self::ReplayFuture<'a> {
    panic!("no test replays")
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    Box::pin(poll_fn(move |context| self.with(|store| store.deletions.poll(persistence_id, context.waker()))))
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    ready(Ok(0))
  }
}

pub fn repr_of(persistence_id: &str, sequence_nr: u64, payload: Message) -> PersistentRepr {
  PersistentRepr {
    persistence_id: persistence_id.into(),
    sequence_nr,
    writer_uuid: Default::default(),
    timestamp_millis: 0,
    manifest: Default::default(),
    tags: Vec::new(),
    deleted: false,
    payload,
    sender: None,
  }
}

/// An atomic write of one event.
pub fn write_of(persistence_id: &str, sequence_nr: u64, event: String) -> PersistentEnvelope {
  let repr = KernelArc::new(repr_of(persistence_id, sequence_nr, Message::new(event)));
  PersistentEnvelope::Atomic(AtomicWrite::new(vec![repr]).expect("one persistence id"))
}
