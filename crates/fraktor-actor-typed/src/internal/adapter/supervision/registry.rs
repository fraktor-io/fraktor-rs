// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The supervision records of the actors one recipe starts.

use alloc::{sync::Arc, vec::Vec};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use spin::Mutex;

use crate::internal::adapter::supervision::SupervisionRecords;

/// The [`SupervisionRecords`] of each actor a recipe starts, by the actor's
/// reference.
///
/// The kernel builds a new instance of an actor from its recipe on every
/// restart, and the recipe is the one thing the incarnations share, so the
/// recipe keeps the records and hands each incarnation those of its actor.
#[derive(Clone)]
pub(crate) struct SupervisionRegistry {
  entries: Arc<Mutex<Vec<(ClassicActorRef, SupervisionRecords)>>>,
}

impl SupervisionRegistry {
  /// A registry that knows no actor yet.
  pub(crate) fn new() -> Self {
    Self { entries: Arc::new(Mutex::new(Vec::new())) }
  }

  /// Returns the records of `owner` for a new incarnation of it, without
  /// the failures an earlier incarnation recorded, and forgets the records
  /// of actors that have stopped.
  pub(crate) fn incarnation(&self, owner: &ClassicActorRef) -> SupervisionRecords {
    let (records, pruned) = {
      let mut entries = self.entries.lock();
      let mut pruned = Vec::new();
      let mut index = 0;
      while index < entries.len() {
        if entries[index].0 != *owner && entries[index].0.is_terminated() {
          pruned.push(entries.swap_remove(index));
        } else {
          index += 1;
        }
      }
      let found = entries.iter().find(|(existing, _)| existing == owner).map(|(_, records)| records.clone());
      let records = match found {
        | Some(records) => records,
        | None => {
          let records = SupervisionRecords::new();
          entries.push((owner.clone(), records.clone()));
          records
        },
      };
      (records, pruned)
    };
    drop(pruned);
    records.forget_failures();
    records
  }

  /// Forgets the records of `owner`, which has stopped.
  pub(crate) fn forget(&self, owner: &ClassicActorRef) {
    let removed = {
      let mut entries = self.entries.lock();
      entries.iter().position(|(existing, _)| existing == owner).map(|index| entries.swap_remove(index))
    };
    drop(removed);
  }
}
