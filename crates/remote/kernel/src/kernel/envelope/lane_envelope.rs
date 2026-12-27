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

//! Envelope metadata retained through partitioning and deserialization.

use super::{CodecAssociation, EnvelopeHeader, HeaderRef, PooledFrame};
use crate::kernel::{queue_distribution::ActorSelectionQueueDistributor, serialization::SerializerIdentities};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_remote_kernel_domain::artery_codec_stage::partition_inbound_lane;

/// A decoded envelope containing a pooled frame until its lane replaces it with the message.
pub struct LaneEnvelope<T> {
  /// The decoded and decompressed Artery header.
  pub header: EnvelopeHeader,
  /// Addressed actor, absent on control markers.
  pub recipient: Option<ActorRef>,
  /// Original sender when specified.
  pub sender: Option<ActorRef>,
  /// Admitted origin at header decode time.
  pub association: Option<CodecAssociation>,
  /// Lane assigned to a control marker before partitioning.
  pub lane: usize,
  /// Serialized frame or reconstructed message.
  pub message: T,
  pub(crate) offset: usize,
  /// What the serializers of the receiving system write as their identifiers.
  pub(crate) serializers: SerializerIdentities,
}

impl LaneEnvelope<PooledFrame> {
  /// Selects the partition for a recipient or the assigned lane for an unaddressed marker.
  #[must_use]
  pub fn partition(&self, lanes: usize) -> usize {
    let Some(recipient) = &self.recipient else {
      return self.lane;
    };
    let mut key = recipient.uid();
    if self.header.serializer == self.serializers.selection() {
      key = self.payload().and_then(ActorSelectionQueueDistributor::path_hash_from_bytes).unwrap_or(key);
    }
    partition_inbound_lane(lanes, key as u64, self.header.origin_uid)
  }

  pub(crate) fn payload(&self) -> Option<&[u8]> {
    self.message.bytes().get(self.offset..)
  }

  pub(crate) fn is_marker(&self, manifest: &str) -> bool {
    self.header.serializer == self.serializers.artery()
      && matches!(&self.header.manifest, HeaderRef::Literal(text) if text.as_ref() == manifest)
  }

  pub(crate) fn copy_for_lane(&self, lane: usize) -> Self {
    Self {
      header: self.header.clone(),
      recipient: self.recipient.clone(),
      sender: self.sender.clone(),
      association: self.association.clone(),
      lane,
      message: self.message.copy_for_lane(),
      offset: self.offset,
      serializers: self.serializers,
    }
  }

  pub(crate) fn with_message<M>(self, message: M) -> LaneEnvelope<M> {
    LaneEnvelope {
      header: self.header,
      recipient: self.recipient,
      sender: self.sender,
      association: self.association,
      lane: self.lane,
      message,
      offset: 0,
      serializers: self.serializers,
    }
  }
}
