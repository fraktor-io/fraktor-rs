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

//! First lookups whose origin has no association yet (InboundCompressions.scala:129-205).

use alloc::collections::BTreeSet;

use super::{AssociationCompression, CompressionSettings, TableKind};

#[cfg(test)]
#[path = "pending_lookups_test.rs"]
mod tests;

/// Only the identity of an empty counter is needed before the handshake. The two
/// advertisement timers run independently, as do their sets of origins.
#[derive(Default)]
pub(crate) struct PendingLookups {
  actor_refs: BTreeSet<u64>,
  manifests: BTreeSet<u64>,
}

impl PendingLookups {
  /// Keep each distinct origin until its handshake or the next advertisement of this kind.
  pub(crate) fn record(&mut self, uid: u64, kind: TableKind, settings: CompressionSettings) {
    let origins = match kind {
      | TableKind::ActorRef if !settings.actor_refs().is_disabled() => &mut self.actor_refs,
      | TableKind::Manifest if !settings.manifests().is_disabled() => &mut self.manifests,
      | _ => return,
    };
    origins.insert(uid);
  }

  /// Materialize just the counters that belong to the newly registered peer.
  pub(crate) fn on_handshake(&mut self, uid: u64, compression: &mut AssociationCompression) {
    for kind in self.take(uid).into_iter().flatten() {
      compression.look_up(kind);
    }
  }

  /// Removes `uid` and returns the kinds that it looked up.
  pub(super) fn take(&mut self, uid: u64) -> [Option<TableKind>; 2] {
    [
      self.actor_refs.remove(&uid).then_some(TableKind::ActorRef),
      self.manifests.remove(&uid).then_some(TableKind::Manifest),
    ]
  }

  /// The origins that wait for the timer of `kind`.
  pub(super) fn origins(&self, kind: TableKind) -> impl Iterator<Item = u64> + '_ {
    match kind {
      | TableKind::ActorRef => &self.actor_refs,
      | TableKind::Manifest => &self.manifests,
    }
    .iter()
    .copied()
  }

  /// Each timer visits its own origins. Closing an unassociated origin removes
  /// both counters (`InboundCompressions.scala:161-173,193-205,217-220`).
  pub(crate) fn expire(&mut self, kind: TableKind) {
    let (due, other) = match kind {
      | TableKind::ActorRef => (&mut self.actor_refs, &mut self.manifests),
      | TableKind::Manifest => (&mut self.manifests, &mut self.actor_refs),
    };
    for uid in due.iter() {
      other.remove(uid);
    }
    due.clear();
  }
}
