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

//! Compression settings with checked table sizes (`ArterySettings.scala:304-337`).

use fraktor_remote_kernel_domain::compression_table::HeavyHitterCapacity;

use crate::kernel::{
  artery::artery_settings::{CompressionValues, InvalidArterySetting},
  serialization::CompressionLimits,
};

/// The compression settings of an association. Pekko refuses a table size when it creates the tables
/// (`InboundCompressions.scala:126,137`, `TopHeavyHitters.scala:37-40`); here the association checks it
/// once, so its tables and timers only see sizes that work.
#[derive(Clone, Copy)]
pub(crate) struct CompressionSettings {
  values: CompressionValues,
  actor_refs: HeavyHitterCapacity,
  manifests: HeavyHitterCapacity,
}

impl CompressionSettings {
  /// Checks the table sizes of `values`.
  pub(crate) fn new(values: CompressionValues) -> Result<Self, InvalidArterySetting> {
    let (actor_refs, manifests) = (values.actor_refs.capacity()?, values.manifests.capacity()?);
    Ok(Self { values, actor_refs, manifests })
  }

  pub(crate) const fn values(&self) -> &CompressionValues {
    &self.values
  }

  pub(super) const fn actor_refs(&self) -> HeavyHitterCapacity {
    self.actor_refs
  }

  pub(super) const fn manifests(&self) -> HeavyHitterCapacity {
    self.manifests
  }

  /// The largest tables to accept from a peer: the configured sizes, and no limit for a table that
  /// is off (`ArteryMessageSerializer.scala:62-74,207-214`).
  pub(crate) const fn limits(&self) -> CompressionLimits {
    CompressionLimits::new(self.actor_refs.max() as usize, self.manifests.max() as usize)
  }
}
