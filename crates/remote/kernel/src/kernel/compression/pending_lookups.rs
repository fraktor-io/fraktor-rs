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

/// Only the identity of an empty counter is needed before the handshake. The two
/// advertisement timers run independently, as do their sets of origins.
#[derive(Default)]
pub(crate) struct PendingLookups {
  actor_refs: BTreeSet<u64>,
  manifests: BTreeSet<u64>,
}

impl PendingLookups {
  // One association normally has a single peer. Allow overlapping restarts but
  // keep at most 64 identifiers in total, even if every frame names a new origin.
  const MAX_PER_KIND: usize = 32;

  /// The first distinct origins keep their slots until a handshake or timer frees them.
  pub(crate) fn record(&mut self, uid: u64, kind: TableKind, settings: CompressionSettings) {
    let origins = match kind {
      | TableKind::ActorRef if !settings.actor_refs().is_disabled() => &mut self.actor_refs,
      | TableKind::Manifest if !settings.manifests().is_disabled() => &mut self.manifests,
      | _ => return,
    };
    if origins.len() < Self::MAX_PER_KIND {
      origins.insert(uid);
    }
  }

  /// Materialize just the counters that belong to the newly registered peer.
  pub(crate) fn on_handshake(&mut self, uid: u64, compression: &mut AssociationCompression) {
    if self.actor_refs.remove(&uid) {
      compression.look_up(TableKind::ActorRef);
    }
    if self.manifests.remove(&uid) {
      compression.look_up(TableKind::Manifest);
    }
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

#[cfg(test)]
#[path = "pending_lookups_test.rs"]
mod tests;
