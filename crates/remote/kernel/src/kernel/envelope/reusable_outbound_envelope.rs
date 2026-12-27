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

//! The send queue's lease on a reusable slot (Codecs.scala:211-216).

use super::{OutboundEnvelope, OutboundEnvelopePool};
use alloc::boxed::Box;
use fraktor_actor_kernel::kernel::sync::Arc;

/// A queued message. Dropping the lease clears its references and returns the slot to the pool.
pub struct ReusableOutboundEnvelope<M> {
  pool: Arc<OutboundEnvelopePool<M>>,
  slot: Option<Box<Option<OutboundEnvelope<M>>>>,
}

impl<M> ReusableOutboundEnvelope<M> {
  pub(super) fn new(pool: Arc<OutboundEnvelopePool<M>>, slot: Box<Option<OutboundEnvelope<M>>>) -> Self {
    Self { pool, slot: Some(slot) }
  }

  pub(crate) fn envelope(&self) -> &OutboundEnvelope<M> {
    self.slot.as_deref().and_then(Option::as_ref).expect("only Drop takes a filled slot")
  }

  /// Takes the envelope out and returns its slot to the pool.
  pub(crate) fn into_envelope(mut self) -> OutboundEnvelope<M> {
    self.slot.as_deref_mut().and_then(Option::take).expect("only Drop takes a filled slot")
  }
}

impl<M> Drop for ReusableOutboundEnvelope<M> {
  fn drop(&mut self) {
    if let Some(slot) = self.slot.take() {
      self.pool.release(slot);
    }
  }
}
