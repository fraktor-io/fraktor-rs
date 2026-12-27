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

//! A journal and snapshot store whose calls end as a test says.

use std::{
  future::{poll_fn, ready, Future, Ready},
  mem,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Poll, Waker},
};

use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback, WriteResult},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
};

const CAUSE: &str = "the script says so";

type Boxed<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// How the next calls end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Script {
  Succeed,
  Fail,
  /// Not before `end_held`.
  Hold,
}

#[derive(Default)]
struct HeldCall {
  succeeds: Option<bool>,
  waker: Option<Waker>,
}

struct Shared {
  script: Script,
  reached: usize,
  held: Arc<Mutex<HeldCall>>,
}

/// Clones share the script, so a test keeps one.
#[derive(Clone)]
pub(super) struct ScriptedPlugin(Arc<Mutex<Shared>>);

impl ScriptedPlugin {
  pub(super) fn new() -> Self {
    Self(Arc::new(Mutex::new(Shared { script: Script::Succeed, reached: 0, held: Arc::default() })))
  }

  pub(super) fn follow(&self, script: Script) {
    self.0.lock().expect("the script").script = script;
  }

  /// Returns the number of calls since the last time.
  pub(super) fn take_reached(&self) -> usize {
    mem::take(&mut self.0.lock().expect("the script").reached)
  }

  /// Ends the last call that was held.
  pub(super) fn end_held(&self, succeeds: bool) {
    let held = Arc::clone(&self.0.lock().expect("the script").held);
    let waker = {
      let mut held = held.lock().expect("the held call");
      held.succeeds = Some(succeeds);
      held.waker.take()
    };
    waker.expect("somebody polls the held call").wake();
  }

  /// Counts a call and answers whether it succeeds.
  async fn call(&self) -> bool {
    let (script, held) = {
      let mut shared = self.0.lock().expect("the script");
      shared.reached += 1;
      if shared.script == Script::Hold {
        shared.held = Arc::default();
      }
      (shared.script, Arc::clone(&shared.held))
    };
    if script != Script::Hold {
      return script == Script::Succeed;
    }
    poll_fn(|context| {
      let mut held = held.lock().expect("the held call");
      held.waker = Some(context.waker().clone());
      held.succeeds.map_or(Poll::Pending, Poll::Ready)
    })
    .await
  }

  async fn journal_call(&self) -> Result<(), JournalError> {
    self.call().await.then_some(()).ok_or_else(|| JournalError::IoFailure(CAUSE.into()))
  }

  async fn store_call(&self) -> Result<(), SnapshotError> {
    self.call().await.then_some(()).ok_or_else(|| SnapshotError::Unavailable(CAUSE.into()))
  }
}

impl JournalPort for ScriptedPlugin {
  type WriteFuture<'a> = Boxed<'a, WriteResult>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type DeleteFuture<'a> = Boxed<'a, Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Boxed<'a, Result<u64, JournalError>>;

  fn write_messages(&self, _: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    Box::pin(async move { self.journal_call().await.map(|()| Vec::new()) })
  }

  fn replay_messages<'a>(&'a self, _: &'a str, _: u64, _: u64, _: u64, _: RecoveryCallback) -> Self::ReplayFuture<'a> {
    ready(Ok(()))
  }

  fn delete_messages_to<'a>(&'a self, _: &'a str, _: u64) -> Self::DeleteFuture<'a> {
    Box::pin(self.journal_call())
  }

  /// There is no event, so a replay ends after this call.
  fn read_highest_sequence_nr<'a>(&'a self, _: &'a str, _: u64) -> Self::HighestSeqNrFuture<'a> {
    Box::pin(async move { self.journal_call().await.map(|()| 0) })
  }
}

impl SnapshotStorePort for ScriptedPlugin {
  type LoadFuture<'a> = Boxed<'a, Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Boxed<'a, Result<(), SnapshotError>>;
  type DeleteFuture<'a> = Boxed<'a, Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Boxed<'a, Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    Box::pin(async move { self.store_call().await.map(|()| None) })
  }

  fn save_snapshot(&self, _: SnapshotRecord) -> Self::SaveFuture<'_> {
    Box::pin(self.store_call())
  }

  /// The deletion after a failed save, which names no timestamp, always fails at once.
  fn delete_snapshot<'a>(&'a self, _: &'a str, _: u64, timestamp_millis: Option<u64>) -> Self::DeleteFuture<'a> {
    if timestamp_millis.is_none() {
      self.follow(Script::Fail);
    }
    Box::pin(self.store_call())
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    Box::pin(self.store_call())
  }
}
