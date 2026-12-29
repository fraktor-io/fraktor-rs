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

//! A journal in memory that does each operation when a test gives it a token.
//!
//! Follows Pekko v2.0.0
//! `persistence/src/test/scala/org/apache/pekko/persistence/journal/SteppingInmemJournal.scala`.
//! The journal actor tests of the persistence test kit have the same journal.

use std::{
  collections::VecDeque,
  future::{poll_fn, Future},
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Poll, Waker},
};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, Props};
use fraktor_persistence_kernel::journal::AsyncWriteJournal;
use fraktor_persistence_port::journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback, WriteResult};
use fraktor_persistence_testkit::memory::InMemoryJournal;

type Boxed<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Allows the journal one operation. The sender gets [`TokenConsumed`] after it.
pub(crate) struct Token;

#[derive(Clone)]
pub(crate) struct TokenConsumed;

/// Where an operation finds its token.
#[derive(Default)]
struct Slot {
  token: Option<ActorRef>,
  waker: Option<Waker>,
}

#[derive(Default)]
struct Queues {
  /// Operations without a token.
  operations: VecDeque<Arc<Mutex<Slot>>>,
  /// Tokens without an operation.
  tokens: VecDeque<ActorRef>,
}

#[derive(Default)]
pub(crate) struct SteppingJournal {
  store: InMemoryJournal,
  queues: Mutex<Queues>,
}

impl SteppingJournal {
  pub(crate) fn props() -> Props {
    AsyncWriteJournal::props_with_plugin_internal(Self::default, |journal, context, message| {
      if !message.is::<Token>() {
        return Ok(Some(message));
      }
      journal.take(context.sender());
      Ok(None)
    })
  }

  fn take(&self, token: ActorRef) {
    let mut queues = self.queues.lock().expect("the queues");
    let Some(operation) = queues.operations.pop_front() else {
      queues.tokens.push_back(token);
      return;
    };
    drop(queues);
    let mut slot = operation.lock().expect("the slot");
    slot.token = Some(token);
    let waker = slot.waker.take();
    drop(slot);
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  /// Gives the operation a waiting token, or puts it into the queue.
  fn enqueue(&self) -> Arc<Mutex<Slot>> {
    let mut queues = self.queues.lock().expect("the queues");
    let token = queues.tokens.pop_front();
    let waits = token.is_none();
    let slot = Arc::new(Mutex::new(Slot { token, waker: None }));
    if waits {
      queues.operations.push_back(Arc::clone(&slot));
    }
    slot
  }

  /// Does `operation` with a token. Its first poll, in the turn of the journal,
  /// decides its place in the queue.
  async fn step<T>(&self, operation: impl Future<Output = T>) -> T {
    let slot = self.enqueue();
    let token = poll_fn(|context| {
      let mut slot = slot.lock().expect("the slot");
      slot.waker = Some(context.waker().clone());
      slot.token.take().map_or(Poll::Pending, Poll::Ready)
    })
    .await;
    let result = operation.await;
    token.tell(TokenConsumed, token.no_sender());
    result
  }
}

impl JournalPort for SteppingJournal {
  type WriteFuture<'a> = Boxed<'a, WriteResult>;
  type ReplayFuture<'a> = Boxed<'a, Result<(), JournalError>>;
  type DeleteFuture<'a> = Boxed<'a, Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Boxed<'a, Result<u64, JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    Box::pin(self.step(self.store.write_messages(batches)))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let replay = self.store.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback);
    Box::pin(self.step(replay))
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    Box::pin(self.step(self.store.delete_messages_to(persistence_id, to_sequence_nr)))
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    Box::pin(self.step(self.store.read_highest_sequence_nr(persistence_id, from_sequence_nr)))
  }
}
