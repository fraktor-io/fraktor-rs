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

//! The inbound tables of all peers (`InboundCompressionsImpl`, `InboundCompressions.scala:114-220`).

use alloc::{boxed::Box, collections::BTreeMap, vec::Vec};

use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::LockFactory;

use super::{pending_lookups::PendingLookups, AdvertisementContext, CompressionSettings, TableKind};
use crate::kernel::{
  artery::artery_settings::{CompressionValues, InvalidArterySetting},
  envelope::CodecAssociation,
  sync::LockCell,
};

/// The origins whose tables a frame opened.
#[derive(Default)]
struct Origins {
  associated: BTreeMap<u64, CodecAssociation>,
  /// Origins that looked an id up before their handshake.
  waiting: PendingLookups,
}

/// Offers each peer of the ordinary inbound stream the tables of its own frames.
///
/// One system has one of these. It outlives the inbound streams (`ArteryTransport.scala:313-317`), so each
/// [`DecoderStage`](crate::kernel::artery::codec_stages::DecoderStage) that replaces a failed one gets the same.
/// The tables of a peer open with its first frame, and the timer of a kind visits every origin that has a table of
/// that kind. An offer without an acknowledgement is resent by that same timer: Pekko has no other one for it
/// (`Codecs.scala:407-419`, `InboundCompressions.scala:550-574`).
pub struct InboundCompressions {
  settings: CompressionSettings,
  context: Box<dyn AdvertisementContext>,
  origins: LockCell<Origins>,
}

impl InboundCompressions {
  /// Starts without tables.
  ///
  /// # Errors
  ///
  /// [`InvalidArterySetting`] when a table size is unsupported (`TopHeavyHitters.scala:37-40`).
  pub fn new(
    settings: CompressionValues,
    context: impl AdvertisementContext + 'static,
  ) -> Result<Self, InvalidArterySetting> {
    let settings = CompressionSettings::new(settings)?;
    let origins = LockCell::new(SpinLockFactory.new_lock(), Origins::default());
    Ok(Self { settings, context: Box::new(context), origins })
  }

  pub(crate) const fn settings(&self) -> &CompressionValues {
    self.settings.values()
  }

  /// A frame of `origin_uid` looks an id of `kind` up, which opens the table
  /// (`InboundCompressions.scala:145-146,178-179`).
  pub(crate) fn look_up(&self, origin_uid: u64, kind: TableKind, association: Option<&CodecAssociation>) {
    match association {
      | Some(association) => {
        association.with_compression(|tables| tables.look_up(kind));
        self.track(association);
      },
      | None => self.origins.with(|origins| origins.waiting.record(origin_uid, kind, self.settings)),
    }
  }

  /// The timers visit `association` from now on if it has an open table. Lookups from before its handshake
  /// count for it.
  pub(crate) fn track(&self, association: &CodecAssociation) {
    let uid = association.remote().uid();
    for kind in self.origins.with(|origins| origins.waiting.take(uid)).into_iter().flatten() {
      association.with_compression(|tables| tables.look_up(kind));
    }
    let is_open =
      association.with_compression(|tables| tables.is_open(TableKind::ActorRef) || tables.is_open(TableKind::Manifest));
    if is_open {
      drop(self.origins.with(|origins| origins.associated.insert(uid, association.clone())));
    }
  }

  /// The advertisement timer of `kind` fired (`runNextActorRefAdvertisement`,
  /// `runNextClassManifestAdvertisement`). A peer that `associations` does not know any more, or that is
  /// quarantined, loses the tables of both kinds.
  pub(crate) fn run_next_advertisement(&self, kind: TableKind, associations: &dyn Fn(u64) -> Option<CodecAssociation>) {
    for uid in self.origins_of(kind) {
      match associations(uid).filter(|found| found.remote().uid() == uid && !self.context.is_quarantined(uid)) {
        | Some(association) => self.advertise(kind, &association),
        | None => self.close(uid),
      }
    }
  }

  /// Drops both inbound tables of `origin_uid` and what was counted for them, when another UID replaces it or it is
  /// quarantined (`Association.scala:320,586`). Its next frame starts from empty tables.
  pub fn close(&self, origin_uid: u64) {
    let (association, _) =
      self.origins.with(|origins| (origins.associated.remove(&origin_uid), origins.waiting.take(origin_uid)));
    if let Some(association) = association {
      drop(association.with_compression(|tables| tables.close_inbound()));
    }
  }

  fn advertise(&self, kind: TableKind, association: &CodecAssociation) {
    self.track(association);
    let uid = association.remote().uid();
    let may_offer = self.context.is_ordinary_stream_active(uid);
    let local = self.context.local();
    if let Some(message) = association.with_compression(|tables| tables.next_advertisement(kind, local, may_offer)) {
      self.context.send_control(uid, message);
    }
  }

  /// The origins with a table of `kind`, in the order of their UIDs.
  fn origins_of(&self, kind: TableKind) -> Vec<u64> {
    let (associated, mut origins) = self.origins.with(|origins| {
      (origins.associated.values().cloned().collect::<Vec<_>>(), origins.waiting.origins(kind).collect::<Vec<_>>())
    });
    let open = associated.iter().filter(|association| association.with_compression(|tables| tables.is_open(kind)));
    origins.extend(open.map(|association| association.remote().uid()));
    origins.sort_unstable();
    origins.dedup();
    origins
  }
}
