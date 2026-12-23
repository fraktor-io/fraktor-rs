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

//! The compression tables of one association (`Association.scala:204-233`,
//! `InboundCompressions.scala:112-205`).

use alloc::{string::String, vec::Vec};

use super::{CompressionMessage, CompressionTable, PeerCompression, TableKind};
use crate::kernel::{compress::HitCounter, control::UniqueAddress};

/// The actor-ref and class-manifest tables an association shares with its current peer. Both kinds
/// are dropped together, so neither can outlive the peer incarnation it was built for.
///
/// Actor refs are kept as the paths the envelope header carries (`HeaderRef::Literal`); resolving a
/// path to an `ActorRef` belongs to the layer that knows the actor system.
pub struct AssociationCompression {
  actor_refs: PeerCompression<String>,
  manifests: PeerCompression<String>,
  /// Created by the first ordinary frame, so a silent peer is offered no table.
  manifest_hits: Option<HitCounter>,
}

impl AssociationCompression {
  /// The default of `manifests.max`.
  const MAX_MANIFESTS: u16 = 256;

  pub(crate) const fn new(peer_uid: u64) -> Self {
    Self { actor_refs: PeerCompression::new(peer_uid), manifests: PeerCompression::new(peer_uid), manifest_hits: None }
  }

  /// The actor-ref tables.
  #[must_use]
  pub const fn actor_refs(&self) -> &PeerCompression<String> {
    &self.actor_refs
  }

  /// The actor-ref tables, mutably.
  pub const fn actor_refs_mut(&mut self) -> &mut PeerCompression<String> {
    &mut self.actor_refs
  }

  /// The class-manifest tables.
  #[must_use]
  pub const fn manifests(&self) -> &PeerCompression<String> {
    &self.manifests
  }

  /// The class-manifest tables, mutably.
  pub const fn manifests_mut(&mut self) -> &mut PeerCompression<String> {
    &mut self.manifests
  }

  /// Applies a control message of the peer and returns the acknowledgement of a table that `local`
  /// uses from now on (`ArteryTransport.scala:520-585`). Pekko acknowledges once the encoder has the
  /// table; the lane reads this one, so the install ends here.
  pub(crate) fn receive(&mut self, message: CompressionMessage, local: &UniqueAddress) -> Option<CompressionMessage> {
    match message {
      | CompressionMessage::Advertisement { kind, from, table } => {
        let tables = self.tables_mut(kind);
        if !tables.on_advertisement(from.uid(), table, local.uid()) {
          return None;
        }
        let version = tables.outbound_mut().finish_install()?;
        Some(CompressionMessage::Ack { kind, from: local.clone(), version })
      },
      | CompressionMessage::Ack { kind, from, version } => {
        self.tables_mut(kind).on_advertisement_ack(from.uid(), version);
        None
      },
    }
  }

  const fn tables_mut(&mut self, kind: TableKind) -> &mut PeerCompression<String> {
    match kind {
      | TableKind::ActorRef => &mut self.actor_refs,
      | TableKind::Manifest => &mut self.manifests,
    }
  }

  /// A frame of the ordinary stream carried `manifest` (`hitClassManifest`, `Codecs.scala:488-503`).
  pub(crate) fn hit_manifest(&mut self, manifest: &str) {
    if self.manifest_hits.is_none() {
      self.manifest_hits = HitCounter::new(Self::MAX_MANIFESTS).ok();
    }
    if let Some(hits) = &mut self.manifest_hits {
      hits.hit(manifest);
    }
  }

  /// The advertisement timer fired: resends the table on offer, or offers the manifests counted
  /// since the last one (`runNextTableAdvertisement`). `may_offer` is whether a new table may start.
  pub(crate) fn next_manifest_advertisement(
    &mut self,
    local: &UniqueAddress,
    may_offer: bool,
  ) -> Option<CompressionMessage> {
    if self.manifests.inbound().versions().is_advertising() {
      if !self.manifests.inbound_mut().on_resend_tick() {
        return None;
      }
      return self.manifest_advertisement(local);
    }
    if !may_offer {
      return None;
    }
    let manifests = self.manifest_hits.as_mut()?.take_hitters()?;
    self.advertise_manifests(manifests, local)
  }

  /// Starts offering `manifests`; `None` while another table is on offer.
  pub(crate) fn advertise_manifests(
    &mut self,
    manifests: Vec<String>,
    local: &UniqueAddress,
  ) -> Option<CompressionMessage> {
    self.manifests.inbound_mut().advertise(manifests)?;
    self.manifest_advertisement(local)
  }

  fn manifest_advertisement(&self, local: &UniqueAddress) -> Option<CompressionMessage> {
    let table = self.manifests.inbound().advertised()?;
    let dictionary = table.entries().iter().cloned().zip(0..).collect();
    let table = CompressionTable::new(table.origin_uid(), table.version(), dictionary);
    Some(CompressionMessage::Advertisement { kind: TableKind::Manifest, from: local.clone(), table })
  }

  /// A handshake registered `peer_uid`; the tables of another incarnation are dropped
  /// (`Association.scala:296-320`).
  pub(crate) fn on_handshake(&mut self, peer_uid: u64) {
    if peer_uid != self.manifests.peer_uid() {
      *self = Self::new(peer_uid);
    }
  }

  /// The peer was quarantined; its tables are dropped in both directions
  /// (`Association.scala:585-586`).
  pub(crate) fn on_quarantine(&mut self) {
    *self = Self::new(self.manifests.peer_uid());
  }

  /// The outbound lane restarted. Its new encoder starts from empty tables (`Codecs.scala:89`),
  /// while the inbound tables outlive the streams (`ArteryTransport.scala:308`).
  pub(crate) fn on_lane_restart(&mut self) {
    self.actor_refs.clear_outbound();
    self.manifests.clear_outbound();
  }
}
