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

//! The tables of one kind and the counts that fill the next one (`InboundCompressions.scala:383-592`).

use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_remote_domain::compression_table::HeavyHitterCapacity;

use super::{CompressionTable, PeerCompression};
use crate::kernel::{artery::artery_settings::HeavyHitterSketch, compress::HitCounter};

/// The tables of one kind that an association shares with its peer, and which entries the peer uses.
pub(super) struct CountedCompression {
  pub(super) tables: PeerCompression<Arc<str>>,
  /// The checked table size (`0` disables counting and advertisements).
  capacity: HeavyHitterCapacity,
  /// Configured frequency sketch implementation.
  sketch: HeavyHitterSketch,
  /// Created by the first hit or lookup, so a silent peer is offered no table.
  hits: Option<HitCounter>,
}

impl CountedCompression {
  pub(super) const fn new(peer_uid: u64, capacity: HeavyHitterCapacity, sketch: HeavyHitterSketch) -> Self {
    Self { tables: PeerCompression::new(peer_uid), capacity, sketch, hits: None }
  }

  /// A frame of the ordinary stream carried `entry`. The empty string keeps the peer in use without
  /// being counted. Does nothing when the table is disabled.
  pub(super) fn hit(&mut self, entry: &str) {
    if self.capacity.is_disabled() {
      return;
    }
    self.hits.get_or_insert_with(|| HitCounter::new(self.capacity, self.sketch)).hit(entry);
  }

  /// Whether a hit or a lookup opened the inbound table.
  pub(super) const fn is_open(&self) -> bool {
    self.hits.is_some()
  }

  /// The advertisement timer fired: the table on offer again, or a new one of the entries counted
  /// most (`runNextTableAdvertisement`). `may_offer` is whether a new table may start.
  pub(super) fn next_advertisement(&mut self, may_offer: bool) -> Option<CompressionTable<Arc<str>>> {
    if self.capacity.is_disabled() {
      return None;
    }
    if self.tables.inbound().versions().is_advertising() {
      if !self.tables.inbound_mut().on_resend_tick() {
        return None;
      }
    } else {
      let entries = self.hits.as_mut().filter(|_| may_offer)?.take_hitters()?;
      self.tables.inbound_mut().advertise(entries.into_iter().map(Arc::from).collect())?;
    }
    let table = self.tables.inbound().advertised()?;
    let dictionary = table.entries().iter().cloned().zip(0..).collect();
    Some(CompressionTable::new(table.origin_uid(), table.version(), dictionary))
  }
}
