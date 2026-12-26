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

use alloc::{string::String, vec::Vec};

use super::{CompressionTable, PeerCompression};
use crate::kernel::{artery::artery_settings::HeavyHitterSketch, compress::HitCounter};

/// The tables of one kind that an association shares with its peer, and which entries the peer uses.
pub(super) struct CountedCompression {
  pub(super) tables: PeerCompression<String>,
  /// Maximum table entries (`0` disables counting and advertisements).
  max_entries: u32,
  /// Configured frequency sketch implementation.
  sketch: HeavyHitterSketch,
  /// Created by the first hit or lookup, so a silent peer is offered no table.
  hits: Option<HitCounter>,
}

impl CountedCompression {
  pub(super) const fn new(peer_uid: u64, max_entries: u32, sketch: HeavyHitterSketch) -> Self {
    Self { tables: PeerCompression::new(peer_uid), max_entries, sketch, hits: None }
  }

  /// A frame of the ordinary stream carried `entry`. The empty string keeps the peer in use without
  /// being counted. Does nothing when the table is disabled (`max_entries == 0`).
  pub(super) fn hit(&mut self, entry: &str) {
    if self.max_entries == 0 {
      return;
    }
    if self.hits.is_none() {
      self.hits = HitCounter::new(self.max_entries, self.sketch).ok();
    }
    if let Some(hits) = &mut self.hits {
      hits.hit(entry);
    }
  }

  /// The advertisement timer fired: the table on offer again, or a new one of the entries counted
  /// most (`runNextTableAdvertisement`). `may_offer` is whether a new table may start.
  pub(super) fn next_advertisement(&mut self, may_offer: bool) -> Option<CompressionTable<String>> {
    if self.max_entries == 0 {
      return None;
    }
    if self.tables.inbound().versions().is_advertising() {
      if !self.tables.inbound_mut().on_resend_tick() {
        return None;
      }
    } else {
      let entries: Vec<String> = self.hits.as_mut().filter(|_| may_offer)?.take_hitters()?;
      self.tables.inbound_mut().advertise(entries)?;
    }
    let table = self.tables.inbound().advertised()?;
    let dictionary = table.entries().iter().cloned().zip(0..).collect();
    Some(CompressionTable::new(table.origin_uid(), table.version(), dictionary))
  }
}
