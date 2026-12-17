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

//! Outbound queue index and inbound lane partitioning for `ActorSelection` (`ArteryTransport.scala:1039-1118`).

use core::str::from_utf8;

use fraktor_remote_kernel_domain::envelope_header::{ProtoField, WireType};

use super::{SelectionEnvelope, SelectionPathElement};

/// Computes deterministic outbound queue indices and inbound lane partitions for `ActorSelection`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActorSelectionQueueDistributor;

impl ActorSelectionQueueDistributor {
  /// Base queue index for ordinary outbound lanes (`ArteryTransport.OrdinaryStreamId`).
  pub const ORDINARY_QUEUE_INDEX: usize = 2;

  /// Computes the outbound queue index for `elements` across `outbound_lanes`.
  #[must_use]
  pub fn outbound_queue_index(elements: &[SelectionPathElement], outbound_lanes: usize) -> usize {
    if outbound_lanes <= 1 {
      return Self::ORDINARY_QUEUE_INDEX;
    }
    let non_negative = (Self::path_hash_from_elements(elements) & i32::MAX) as usize;
    Self::ORDINARY_QUEUE_INDEX + (non_negative % outbound_lanes)
  }

  /// Computes the inbound lane partition hash (`ArteryTransport.scala:1039-1042`).
  #[must_use]
  pub const fn inbound_lane_partition_hash(destination_hash: i32, origin_uid: i64) -> i32 {
    let uid_bits = origin_uid as u64;
    let uid_hash = (uid_bits ^ (uid_bits >> 32)) as i32;
    23_i32.wrapping_mul(23_i32.wrapping_add(destination_hash)).wrapping_add(uid_hash)
  }

  /// Computes the inbound lane index in `0..inbound_lanes` (`0` when `inbound_lanes <= 1`).
  #[must_use]
  pub fn inbound_lane(destination_hash: i32, origin_uid: i64, inbound_lanes: usize) -> usize {
    if inbound_lanes <= 1 {
      return 0;
    }
    let hash = i64::from(Self::inbound_lane_partition_hash(destination_hash, origin_uid));
    let lanes = inbound_lanes.min(i64::MAX as usize) as i64;
    (hash % lanes).unsigned_abs() as usize
  }

  /// Computes the path hash of a structured [`SelectionEnvelope`] (`ArteryTransport.scala:1106-1118`).
  #[must_use]
  pub fn path_hash_from_envelope(envelope: &SelectionEnvelope) -> i32 {
    Self::path_hash_from_elements(envelope.patterns())
  }

  /// Computes the path hash directly from a slice of [`SelectionPathElement`] values.
  #[must_use]
  pub fn path_hash_from_elements(elements: &[SelectionPathElement]) -> i32 {
    let mut hash = 23_i32;
    for element in elements {
      hash = hash.wrapping_mul(23).wrapping_add(element.pattern_type_number());
      if let Some(matcher) = element.matcher() {
        hash = hash.wrapping_mul(23).wrapping_add(Self::utf16_hash(matcher));
      }
    }
    hash
  }

  /// Parses the path hash from a Protobuf `SelectionEnvelope` slice (`ArteryTransport.scala:1044-1104`).
  #[must_use]
  pub fn path_hash_from_bytes(bytes: &[u8]) -> Option<i32> {
    let (mut hash, mut pos) = (23_i32, 0_usize);
    while pos < bytes.len() {
      let field = ProtoField::read(bytes, pos)?;
      if field.key.field() == 3 {
        if field.key.wire_type() != WireType::LengthDelimited {
          return None;
        }
        hash = Self::hash_selection_message(&bytes[field.value_start..field.value_end], hash)?;
      }
      pos = field.value_end;
    }
    Some(hash)
  }

  fn hash_selection_message(bytes: &[u8], current_hash: i32) -> Option<i32> {
    let (mut pattern_type, mut matcher_hash, mut pos) = (None, None, 0_usize);
    while pos < bytes.len() {
      let field = ProtoField::read(bytes, pos)?;
      match field.key.field() {
        | 1 if field.key.wire_type() == WireType::Varint => pattern_type = Some(field.value as i32),
        | 2 if field.key.wire_type() == WireType::LengthDelimited => {
          matcher_hash = Some(Self::utf16_hash(from_utf8(&bytes[field.value_start..field.value_end]).ok()?));
        },
        | 1 | 2 => return None,
        | _ => {},
      }
      pos = field.value_end;
    }
    let next = current_hash.wrapping_mul(23).wrapping_add(pattern_type?);
    Some(matcher_hash.map_or(next, |matcher| next.wrapping_mul(23).wrapping_add(matcher)))
  }

  fn utf16_hash(value: &str) -> i32 {
    value.encode_utf16().fold(0_i32, |h, u| h.wrapping_mul(31).wrapping_add(i32::from(u)))
  }
}
