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

//! The peer incarnation and its shared compression state.

use crate::kernel::{
  artery::artery_settings::{CompressionValues, InvalidArterySetting},
  compression::{AssociationCompression, CompressionMessage, CompressionSettings, TableKind},
  control::UniqueAddress,
  sync::LockCell,
};
use fraktor_actor_kernel::kernel::sync::{Arc, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

/// Shared compression tables and remote identity for one admitted peer.
#[derive(Clone)]
pub struct CodecAssociation {
  remote: UniqueAddress,
  compression: Arc<LockCell<AssociationCompression>>,
}

impl CodecAssociation {
  /// Allocates the peer's tables and frequency sketches.
  ///
  /// # Errors
  ///
  /// Returns the invalid table setting if a configured capacity is unsupported.
  pub fn new(remote: UniqueAddress, settings: CompressionValues) -> Result<Self, InvalidArterySetting> {
    let tables = AssociationCompression::new(remote.uid(), CompressionSettings::new(settings)?);
    Ok(Self { remote, compression: Arc::new(LockCell::new(SpinLockFactory.new_lock(), tables)) })
  }

  /// The address and incarnation that own the tables.
  #[must_use]
  pub const fn remote(&self) -> &UniqueAddress {
    &self.remote
  }

  /// Produces this peer's next compression advertisement on a timer tick.
  #[must_use]
  pub fn next_advertisement(&self, kind: TableKind, local: &UniqueAddress) -> Option<CompressionMessage> {
    self.with_compression(|tables| tables.next_advertisement(kind, local, true))
  }

  /// Installs an advertised table or confirms a previously sent table.
  /// Returns an acknowledgement when the encoder accepts the new table.
  #[must_use]
  pub fn receive(&self, message: CompressionMessage, local: &UniqueAddress) -> Option<CompressionMessage> {
    self.with_compression(|tables| tables.receive(message, local))
  }

  pub(crate) fn with_compression<R>(&self, operation: impl FnOnce(&mut AssociationCompression) -> R) -> R {
    self.compression.with(operation)
  }
}
