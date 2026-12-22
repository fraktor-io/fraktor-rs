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

//! `CompressionProtocol.ActorRefCompressionAdvertisement` (`ArteryControlFormats.proto:40-50`).

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

use crate::kernel::control::UniqueAddress;

/// Wire advertisement of an actor-ref compression table (`manifest = "f"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorRefCompressionAdvertisement {
  from: UniqueAddress,
  origin_uid: u64,
  table_version: i8,
  entries: Vec<(ActorRef, u32)>,
}

impl ActorRefCompressionAdvertisement {
  /// Creates an actor-ref compression table advertisement.
  #[must_use]
  pub const fn new(from: UniqueAddress, origin_uid: u64, table_version: i8, entries: Vec<(ActorRef, u32)>) -> Self {
    Self { from, origin_uid, table_version, entries }
  }

  /// The advertising system.
  #[must_use]
  pub const fn from(&self) -> &UniqueAddress {
    &self.from
  }

  /// The origin UID the table applies to.
  #[must_use]
  pub const fn origin_uid(&self) -> u64 {
    self.origin_uid
  }

  /// The compression table version byte.
  #[must_use]
  pub const fn table_version(&self) -> i8 {
    self.table_version
  }

  /// The `(actor_ref, compressed_id)` mappings.
  #[must_use]
  pub fn entries(&self) -> &[(ActorRef, u32)] {
    &self.entries
  }
}
