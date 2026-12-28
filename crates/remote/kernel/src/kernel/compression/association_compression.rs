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

use core::mem::replace;

use fraktor_actor_kernel::kernel::sync::Arc;

use super::{
  counted_compression::CountedCompression, CompressionMessage, CompressionSettings, PeerCompression, TableKind,
};
use crate::kernel::{artery::artery_settings::CompressionValues, control::UniqueAddress};

/// The actor-ref and class-manifest tables an association shares with one UID of its peer. Both kinds
/// are dropped together (`InboundCompressions.scala:217-220`), so neither can outlive the peer incarnation
/// it was built for.
///
/// Actor refs are kept as the paths the envelope header carries (`HeaderRef::Literal`); resolving a
/// path to an `ActorRef` belongs to the layer that knows the actor system.
pub struct AssociationCompression {
  settings: CompressionSettings,
  actor_refs: CountedCompression,
  manifests: CountedCompression,
}

impl AssociationCompression {
  pub(crate) const fn new(peer_uid: u64, settings: CompressionSettings) -> Self {
    let sketch = settings.values().frequency_sketch;
    Self {
      settings,
      actor_refs: CountedCompression::new(peer_uid, settings.actor_refs(), sketch),
      manifests: CountedCompression::new(peer_uid, settings.manifests(), sketch),
    }
  }

  /// The configured compression settings for this association.
  #[must_use]
  pub const fn settings(&self) -> &CompressionValues {
    self.settings.values()
  }

  /// The actor-ref tables.
  #[must_use]
  pub const fn actor_refs(&self) -> &PeerCompression<Arc<str>> {
    &self.actor_refs.tables
  }

  /// The actor-ref tables, mutably.
  pub const fn actor_refs_mut(&mut self) -> &mut PeerCompression<Arc<str>> {
    &mut self.actor_refs.tables
  }

  /// The class-manifest tables.
  #[must_use]
  pub const fn manifests(&self) -> &PeerCompression<Arc<str>> {
    &self.manifests.tables
  }

  /// The class-manifest tables, mutably.
  pub const fn manifests_mut(&mut self) -> &mut PeerCompression<Arc<str>> {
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

  /// A frame of the ordinary stream looks its ids up. As in Pekko, a lookup alone puts the peer in
  /// use, even when the id is unknown
  /// (`InboundCompressions.scala:129-130,140-141,145-146,178-179`).
  pub(crate) fn look_up(&mut self, kind: TableKind) {
    self.of_kind(kind).hit("");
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

  /// The peer was quarantined; its tables are dropped in both directions
  /// (`Association.scala:585-586`).
  pub(crate) fn on_quarantine(&mut self) {
    *self = Self::new(self.manifests().peer_uid(), self.settings);
  }

  /// Whether a frame opened the inbound table of `kind`.
  pub(super) fn is_open(&mut self, kind: TableKind) -> bool {
    self.of_kind(kind).is_open()
  }

  /// Closes the inbound tables of both kinds (`InboundCompressions.scala:217-220`) and returns them, to be freed
  /// outside a lock. The tables that the peer offered stay.
  pub(super) fn close_inbound(&mut self) -> Self {
    let mut closed = Self::new(self.manifests().peer_uid(), self.settings);
    self.actor_refs.tables.swap_outbound(&mut closed.actor_refs.tables);
    self.manifests.tables.swap_outbound(&mut closed.manifests.tables);
    replace(self, closed)
  }

  /// The outbound lane restarted. Its new encoder starts from empty tables (`Codecs.scala:89`),
  /// while the inbound tables outlive the streams (`ArteryTransport.scala:308`).
  pub(crate) fn on_lane_restart(&mut self) {
    self.actor_refs.tables.clear_outbound();
    self.manifests.tables.clear_outbound();
  }
}
