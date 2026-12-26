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
//! `InboundCompressions.scala:112-205`, `Codecs.scala:396-400,491,580-595`).

use alloc::string::String;

use fraktor_remote_kernel_domain::compression_table::{HeavyHitterCapacity, HitSampler};

use super::{counted_compression::CountedCompression, CompressionMessage, PeerCompression, TableKind};
use crate::kernel::{
  artery::artery_settings::CompressionValues,
  control::UniqueAddress,
  envelope::{EnvelopeHeader, HeaderRef},
};

/// The actor-ref and class-manifest tables an association shares with its current peer. Both kinds
/// are dropped together, so neither can outlive the peer incarnation it was built for.
///
/// Actor refs are kept as the paths the envelope header carries (`HeaderRef::Literal`); resolving a
/// path to an `ActorRef` belongs to the layer that knows the actor system.
pub struct AssociationCompression {
  settings: CompressionValues,
  sampler: HitSampler,
  actor_refs: CountedCompression,
  manifests: CountedCompression,
}

impl AssociationCompression {
  pub(crate) const fn new(peer_uid: u64, settings: CompressionValues, now_nanos: u64) -> Self {
    let actor_refs_max = Self::table_limit(settings.actor_refs.max);
    let manifests_max = Self::table_limit(settings.manifests.max);
    Self {
      settings,
      sampler: HitSampler::new(now_nanos),
      actor_refs: CountedCompression::new(peer_uid, actor_refs_max, settings.frequency_sketch),
      manifests: CountedCompression::new(peer_uid, manifests_max, settings.frequency_sketch),
    }
  }

  const fn table_limit(max: Option<usize>) -> u32 {
    match max {
      | None | Some(0) => 0,
      | Some(value) if value > HeavyHitterCapacity::MAX_SUPPORTED as usize => HeavyHitterCapacity::MAX_SUPPORTED,
      | Some(value) => value as u32,
    }
  }

  /// The configured compression settings for this association.
  #[must_use]
  pub const fn settings(&self) -> &CompressionValues {
    &self.settings
  }

  /// The adaptive hit-sampling state for incoming ordinary-stream frames.
  #[must_use]
  pub const fn sampler(&self) -> &HitSampler {
    &self.sampler
  }

  /// The actor-ref tables.
  #[must_use]
  pub const fn actor_refs(&self) -> &PeerCompression<String> {
    &self.actor_refs.tables
  }

  /// The actor-ref tables, mutably.
  pub const fn actor_refs_mut(&mut self) -> &mut PeerCompression<String> {
    &mut self.actor_refs.tables
  }

  /// The class-manifest tables.
  #[must_use]
  pub const fn manifests(&self) -> &PeerCompression<String> {
    &self.manifests.tables
  }

  /// The class-manifest tables, mutably.
  pub const fn manifests_mut(&mut self) -> &mut PeerCompression<String> {
    &mut self.manifests.tables
  }

  /// Applies a control message of the peer and returns the acknowledgement of a table that `local`
  /// uses from now on (`ArteryTransport.scala:520-585`). Pekko acknowledges once the encoder has the
  /// table; the lane reads this one, so the install ends here.
  pub(crate) fn receive(&mut self, message: CompressionMessage, local: &UniqueAddress) -> Option<CompressionMessage> {
    match message {
      | CompressionMessage::Advertisement { kind, from, table } => {
        let tables = &mut self.of_kind(kind).tables;
        if !tables.on_advertisement(from.uid(), table, local.uid()) {
          return None;
        }
        let version = tables.outbound_mut().finish_install()?;
        Some(CompressionMessage::Ack { kind, from: local.clone(), version })
      },
      | CompressionMessage::Ack { kind, from, version } => {
        self.of_kind(kind).tables.on_advertisement_ack(from.uid(), version);
        None
      },
    }
  }

  const fn of_kind(&mut self, kind: TableKind) -> &mut CountedCompression {
    match kind {
      | TableKind::ActorRef => &mut self.actor_refs,
      | TableKind::Manifest => &mut self.manifests,
    }
  }

  /// Advances the adaptive hit sampler for one ordinary-stream frame at `now_nanos` and returns
  /// whether hits for this frame should be recorded (`Codecs.scala:421,491,580-595`).
  pub(crate) const fn should_sample_message(&mut self, now_nanos: u64) -> bool {
    let (next, record) = self.sampler.record_message(now_nanos, self.settings.enabled());
    self.sampler = next;
    record
  }

  /// Updates the adaptive hit-sampling mask at `now_nanos` (`Codecs.scala:581-595`).
  pub(crate) const fn on_sampling_tick(&mut self, now_nanos: u64) {
    self.sampler = self.sampler.on_tick(now_nanos);
  }

  /// A frame of the ordinary stream looks its ids up. As in Pekko, a lookup alone puts the peer in use,
  /// even when the id is unknown (`InboundCompressions.scala:129-130,140-141,145-146,178-179`).
  pub(crate) fn look_up(&mut self, header: &EnvelopeHeader) {
    let is_id = |reference: &HeaderRef| matches!(reference, HeaderRef::Compressed(_));
    if [&header.recipient, &header.sender].into_iter().flatten().any(is_id) {
      self.actor_refs.hit("");
    }
    if is_id(&header.manifest) {
      self.manifests.hit("");
    }
  }

  /// A frame of the ordinary stream carried `manifest` (`hitClassManifest`, `Codecs.scala:488-503`).
  pub(crate) fn hit_manifest(&mut self, manifest: &str) {
    self.manifests.hit(manifest);
  }

  /// A frame of the ordinary stream came from or went to the actor at `path` (`hitActorRef`,
  /// `Codecs.scala:488-503`). A temporary actor is used once, so its path is not counted
  /// (`InboundCompressions.scala:239-242`).
  pub(crate) fn hit_actor_ref(&mut self, path: &str) {
    self.actor_refs.hit(if Self::is_temporary(path) { "" } else { path });
  }

  /// Whether the first element of the serialized `path` is `temp` (`InternalActorRef.isTemporaryRef`).
  fn is_temporary(path: &str) -> bool {
    let elements = path.split_once("://").map_or(path, |(_, rest)| rest);
    elements.split('/').nth(1) == Some("temp")
  }

  /// The advertisement timer of `kind` fired; returns the table to send, from `local`.
  pub(crate) fn next_advertisement(
    &mut self,
    kind: TableKind,
    local: &UniqueAddress,
    may_offer: bool,
  ) -> Option<CompressionMessage> {
    let table = self.of_kind(kind).next_advertisement(may_offer)?;
    Some(CompressionMessage::Advertisement { kind, from: local.clone(), table })
  }

  /// A handshake registered `peer_uid`; the tables of another incarnation are dropped
  /// (`Association.scala:296-320`).
  pub(crate) fn on_handshake(&mut self, peer_uid: u64, now_nanos: u64) {
    if peer_uid != self.manifests().peer_uid() {
      *self = Self::new(peer_uid, self.settings, now_nanos);
    }
  }

  /// The peer was quarantined; its tables are dropped in both directions
  /// (`Association.scala:585-586`).
  pub(crate) fn on_quarantine(&mut self, now_nanos: u64) {
    *self = Self::new(self.manifests().peer_uid(), self.settings, now_nanos);
  }

  /// The outbound lane restarted. Its new encoder starts from empty tables (`Codecs.scala:89`),
  /// while the inbound tables outlive the streams (`ArteryTransport.scala:308`).
  pub(crate) fn on_lane_restart(&mut self) {
    self.actor_refs.tables.clear_outbound();
    self.manifests.tables.clear_outbound();
  }
}
