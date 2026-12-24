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

//! Collects the events of a replay for the drivers that work on whole batches.

use alloc::{boxed::Box, vec::Vec};
use core::cell::RefCell;

use fraktor_actor_kernel::kernel::sync::{Arc, LendCell};
use fraktor_persistence_port::{journal::JournalRecord, registry::ErasedJournal};

use crate::replay::ReplayFailure;

/// The events of one batch, or those that were read before the journal failed.
pub type ReplayResult = Result<Vec<JournalRecord>, ReplayFailure>;

/// Replays one batch and returns its events when the journal has completed it.
///
/// # Errors
///
/// Returns the failure of the journal, with the events that were read before it.
pub async fn collect_replay(
  journal: &dyn ErasedJournal,
  persistence_id: &str,
  from_sequence_nr: u64,
  to_sequence_nr: u64,
  max: u64,
) -> ReplayResult {
  collect_replay_with_progress(journal, persistence_id, from_sequence_nr, to_sequence_nr, max, || {}).await
}

/// Replays one batch, invoking `on_event` for each replayed event so callers can reset a repeating
/// recovery-event timer (`Eventsourced.scala:758-763, 773-776, 810-821`).
///
/// # Errors
///
/// Returns the failure of the journal, with the events that were read before it.
pub async fn collect_replay_with_progress(
  journal: &dyn ErasedJournal,
  persistence_id: &str,
  from_sequence_nr: u64,
  to_sequence_nr: u64,
  max: u64,
  mut on_event: impl FnMut() + Send + 'static,
) -> ReplayResult {
  let collected = Arc::new(LendCell::new(RefCell::new(Vec::new())));
  let events = Arc::clone(&collected);
  let callback = Box::new(move |event| {
    on_event();
    if let Some(events) = events.lend() {
      events.borrow_mut().push(event);
    }
    Ok(())
  });
  let ended = journal.replay_messages_erased(persistence_id, from_sequence_nr, to_sequence_nr, max, callback).await;
  let events = collected.take().map(RefCell::into_inner).unwrap_or_default();
  match ended {
    | Ok(()) => Ok(events),
    | Err(cause) => Err(ReplayFailure { prefix: events, cause }),
  }
}
