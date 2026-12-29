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

//! A [`HeldJournal`] whose replay stands still before each stored event and before its end.
//!
//! `SteppingInmemJournal.scala` of the Pekko v2.0.0 persistence tests also waits for the test, but before
//! whole operations.

use std::{
  future::{poll_fn, Future},
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Poll, Waker},
};

use fraktor_persistence_kernel::{
  extension::PluginSettings,
  journal::{AsyncWriteJournal, JournalSettings, ReplayFilterSettings},
  replay::ReplayFilterMode,
};
use fraktor_persistence_port::journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback};

use crate::effector::HeldJournal;

#[derive(Default)]
struct Gate {
  /// How many more events may pass.
  passes: usize,
  is_open: bool,
  waker: Option<Waker>,
}

type SharedGate = Arc<Mutex<Gate>>;

/// Waits until `passes` lets the replay go on.
async fn wait(gate: &SharedGate, passes: impl Fn(&mut Gate) -> bool) {
  poll_fn(|context| {
    let mut gate = gate.lock().expect("the gate");
    if passes(&mut gate) {
      return Poll::Ready(());
    }
    gate.waker = Some(context.waker().clone());
    Poll::Pending
  })
  .await;
}

/// The write and the read of the highest sequence number wait for `held`, and a replay for its gate.
#[derive(Clone, Default)]
pub(crate) struct GatedReplayJournal {
  pub(crate) held: HeldJournal,
  /// The gate of the last replay that started.
  gate: Arc<Mutex<Option<SharedGate>>>,
}

impl GatedReplayJournal {
  /// The replay filter would keep the events back until it has seen a whole window of them.
  pub(crate) fn plugin(&self) -> PluginSettings {
    let journal = self.clone();
    let settings =
      JournalSettings::new().with_replay_filter(ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off));
    PluginSettings::new(move |_, _| {
      let journal = journal.clone();
      Ok(AsyncWriteJournal::props(move || journal.clone()))
    })
    .with_journal(settings)
  }

  pub(crate) fn is_replaying(&self) -> bool {
    self.gate.lock().expect("the last gate").is_some()
  }

  /// Lets the replay deliver one event.
  pub(crate) fn deliver_one(&self) {
    let gate = self.gate.lock().expect("the last gate").clone();
    Self::change(&gate.expect("a replay has started"), |gate| gate.passes += 1);
  }

  /// Lets the replay, if one runs, deliver what is left, and end.
  pub(crate) fn finish(&self) {
    let gate = self.gate.lock().expect("the last gate").take();
    if let Some(gate) = gate {
      Self::change(&gate, |gate| gate.is_open = true);
    }
  }

  fn change(gate: &SharedGate, change: impl FnOnce(&mut Gate)) {
    let waker = {
      let mut gate = gate.lock().expect("the gate");
      change(&mut gate);
      gate.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

impl JournalPort for GatedReplayJournal {
  type DeleteFuture<'a> = <HeldJournal as JournalPort>::DeleteFuture<'a>;
  type HighestSeqNrFuture<'a> = <HeldJournal as JournalPort>::HighestSeqNrFuture<'a>;
  type ReplayFuture<'a> = Pin<Box<dyn Future<Output = Result<(), JournalError>> + Send + 'a>>;
  type WriteFuture<'a> = <HeldJournal as JournalPort>::WriteFuture<'a>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    self.held.write_messages(batches)
  }

  fn replay_messages<'a>(
    &'a self,
    _: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    mut recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let gate = SharedGate::default();
    self.gate.lock().expect("the last gate").replace(Arc::clone(&gate));
    let mut rows = self.held.rows();
    rows.retain(|row| (from_sequence_nr..=to_sequence_nr).contains(&row.sequence_nr));
    rows.truncate(max as usize);
    Box::pin(async move {
      for row in rows {
        wait(&gate, |gate| {
          let passes = gate.is_open || gate.passes > 0;
          gate.passes = gate.passes.saturating_sub(1);
          passes
        })
        .await;
        recovery_callback(row)?;
      }
      wait(&gate, |gate| gate.is_open).await;
      Ok(())
    })
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    self.held.delete_messages_to(persistence_id, to_sequence_nr)
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    self.held.read_highest_sequence_nr(persistence_id, from_sequence_nr)
  }
}
