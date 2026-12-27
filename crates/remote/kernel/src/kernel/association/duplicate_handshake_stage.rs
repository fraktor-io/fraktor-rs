// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Inbound `DuplicateHandshakeReq` lane fan-out stage (`DuplicateHandshakeReq.scala`).

use alloc::{vec, vec::Vec};
use core::ops::Range;
use fraktor_remote_kernel_domain::artery_codec_stage::duplication_count;

use fraktor_remote_kernel_domain::association_state::RemoteUidState;

use super::{AssociationRegistry, RoutedHandshakeItem};

/// Duplicates inbound `HandshakeReq` envelopes across all ordinary lanes while the peer
/// association's handshake has not completed yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DuplicateHandshakeStage {
  number_of_lanes: usize,
}

impl DuplicateHandshakeStage {
  /// Creates a stage fanning out initial `HandshakeReq` messages across `number_of_lanes`
  /// (at least 1).
  #[must_use]
  pub fn new(number_of_lanes: usize) -> Self {
    Self { number_of_lanes: duplication_count(number_of_lanes, true, false) }
  }

  pub(crate) fn initial_lanes(self) -> Range<usize> {
    0..self.number_of_lanes
  }

  /// Configured lane count (`>= 1`).
  #[must_use]
  pub const fn number_of_lanes(&self) -> usize {
    self.number_of_lanes
  }

  /// Routes `item` arriving on `lane` for `association_id` using `registry` to check whether
  /// the handshake has completed (`RemoteUidState::UidUnknown`), preserving `lane` on pass-through.
  #[must_use]
  pub fn route<M>(
    &self,
    registry: &AssociationRegistry<M>,
    association_id: u32,
    lane: usize,
    item: RoutedHandshakeItem<M>,
  ) -> Vec<(RoutedHandshakeItem<M>, usize)> {
    match item {
      | RoutedHandshakeItem::User(message) => vec![(RoutedHandshakeItem::User(message), lane)],
      | RoutedHandshakeItem::HandshakeReq(request) => {
        let unknown = registry.association(association_id).is_none_or(|a| a.uid_state() == RemoteUidState::UidUnknown);
        if unknown {
          self.initial_lanes().map(|target| (RoutedHandshakeItem::HandshakeReq(request.clone()), target)).collect()
        } else {
          vec![(RoutedHandshakeItem::HandshakeReq(request), lane)]
        }
      },
    }
  }
}
