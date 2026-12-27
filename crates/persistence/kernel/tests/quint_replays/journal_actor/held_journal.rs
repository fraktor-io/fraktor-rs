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

//! A journal whose calls end when a replay says so.

use std::{
  future::{poll_fn, ready, Future, Ready},
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Poll, Waker},
};

use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};

type Boxed<'a, T> = Pin<Box<dyn Future<Output = Result<T, JournalError>> + Send + 'a>>;

/// A call by a number that tells what it is about.
struct Call {
  about: u64,
  succeeds: Option<bool>,
  waker: Option<Waker>,
}

#[derive(Default)]
struct Shared {
  calls: Vec<Call>,
  events: Vec<JournalRecord>,
  holds_writes: bool,
  replay_buffers: [usize; 4],
  capture: bool,
}

/// Clones share the journal, so its calls go on when the actor makes a new one.
#[derive(Clone)]
pub(super) struct HeldJournal(Arc<Mutex<Shared>>);

impl HeldJournal {
  /// Holds writes, each about the number that is its persistence id, and stores nothing.
  pub(super) fn holding_writes() -> Self {
    Self(Arc::new(Mutex::new(Shared { holds_writes: true, ..Shared::default() })))
  }

  /// Stores writes at once and holds replays, each about its first sequence number, and
  /// reads of the highest sequence number, which are about 0.
  pub(super) fn holding_replays() -> Self {
    Self(Arc::default())
  }

  pub(super) fn capture_buffers(&self) {
    self.with(|s| s.capture = true);
  }

  pub(super) fn replay_buffers(&self) -> [usize; 4] {
    self.with(|s| s.replay_buffers)
  }

  /// What the calls until now were about.
  pub(super) fn calls(&self) -> Vec<u64> {
    self.with(|shared| shared.calls.iter().map(|call| call.about).collect())
  }

  pub(super) fn end(&self, call: usize, succeeds: bool) {
    let waker = self.with(|shared| {
      let call = &mut shared.calls[call];
      call.succeeds = Some(succeeds);
      call.waker.take()
    });
    waker.expect("somebody polls the call").wake();
  }

  fn with<R>(&self, access: impl FnOnce(&mut Shared) -> R) -> R {
    access(&mut self.0.lock().expect("the journal"))
  }

  async fn held(&self, about: u64) -> Result<(), JournalError> {
    let place = self.with(|shared| {
      shared.calls.push(Call { about, succeeds: None, waker: None });
      shared.calls.len() - 1
    });
    let succeeds = poll_fn(|context| {
      self.with(|shared| {
        let call = &mut shared.calls[place];
        call.waker = Some(context.waker().clone());
        call.succeeds.map_or(Poll::Pending, Poll::Ready)
      })
    });
    if succeeds.await {
      Ok(())
    } else {
      Err(JournalError::IoFailure("the replay says so".into()))
    }
  }
}

impl JournalPort for HeldJournal {
  type WriteFuture<'a> = Pin<Box<dyn Future<Output = WriteResult> + Send + 'a>>;
  type ReplayFuture<'a> = Boxed<'a, ()>;
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Boxed<'a, u64>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    Box::pin(async move {
      if self.with(|shared| shared.holds_writes) {
        self.held(batches[0].persistence_id().parse().expect("a number")).await?;
      } else {
        let events = batches.into_iter().flat_map(JournalWriteBatch::into_records);
        self.with(|shared| shared.events.extend(events));
      }
      Ok(Vec::new())
    })
  }

  fn replay_messages<'a>(
    &'a self,
    _: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    mut recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    Box::pin(async move {
      self.held(from_sequence_nr).await?;
      let range = from_sequence_nr..=to_sequence_nr;
      let limit = usize::try_from(max).unwrap_or(usize::MAX);
      let events = self.with(|shared| shared.events.clone()).into_iter();
      events.filter(|event| range.contains(&event.sequence_nr)).take(limit).try_for_each(|mut event| {
        if self.with(|s| s.capture) {
          event.adapter_manifest = "read".into();
          event.tags = vec!["tag".into()];
          self.with(|s| {
            s.replay_buffers = [
              event.persistence_id.as_ptr() as usize,
              event.writer_uuid.as_ptr() as usize,
              event.adapter_manifest.as_ptr() as usize,
              event.tags.as_ptr() as usize,
            ]
          });
        }
        recovery_callback(event)
      })
    })
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    Box::pin(async move {
      self.held(0).await?;
      Ok(self.with(|shared| shared.events.iter().map(|event| event.sequence_nr).max().unwrap_or(0)))
    })
  }
}
