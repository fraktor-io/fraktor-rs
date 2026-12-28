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

//! States that live as long as the actor system.

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
};
use core::mem;

use fraktor_actor_kernel::kernel::{actor::extension::Extension, message::Message};
use fraktor_persistence_kernel_domain::DurableStateRevision;
use fraktor_persistence_port::durable_state::DurableStateError;
use spin::Mutex;

type Slot = (Option<Message>, u64);

/// Keeps the states of the aggregates in [`PersistenceMode::Ephemeral`](fraktor_persistence_typed_domain::PersistenceMode::Ephemeral)
/// by persistence ID, with the revisions of a durable store.
#[derive(Default)]
pub(super) struct EphemeralStates {
  slots: Mutex<BTreeMap<String, Slot>>,
}

impl Extension for EphemeralStates {}

impl EphemeralStates {
  pub(super) fn get(&self, persistence_id: &str) -> Slot {
    self.slots.lock().get(persistence_id).cloned().unwrap_or_default()
  }

  /// Stores `value`, or deletes the state when there is none.
  pub(super) fn write(
    &self,
    persistence_id: &str,
    revision: DurableStateRevision,
    value: Option<Message>,
  ) -> Result<(), DurableStateError> {
    let previous = {
      let mut slots = self.slots.lock();
      let slot = slots.entry(persistence_id.to_string()).or_default();
      let stored = DurableStateRevision::new(slot.1);
      if !stored.accepts(revision) {
        let expected = stored.next().unwrap_or(stored).value();
        return Err(DurableStateError::RevisionConflict { expected, actual: revision.value() });
      }
      mem::replace(slot, (value, revision.value()))
    };
    drop(previous);
    Ok(())
  }
}
