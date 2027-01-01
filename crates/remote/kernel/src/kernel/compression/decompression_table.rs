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

//! The inbound view of a compression table (`DecompressionTable.scala`).

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_remote_domain::compression_table::{CompressionIndex, TableVersion};

use super::UnknownCompressionId;

/// The entries of one table version, indexed by their compressed id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecompressionTable<T> {
  origin_uid: u64,
  version: TableVersion,
  entries: DropOneByOne<Vec<T>>,
}

impl<T> DecompressionTable<T> {
  /// The table `version` of `origin_uid` with `entries` in id order.
  #[must_use]
  pub const fn new(origin_uid: u64, version: TableVersion, entries: Vec<T>) -> Self {
    Self { origin_uid, version, entries: DropOneByOne(entries) }
  }

  /// The UID of the system that owns the table.
  #[must_use]
  pub const fn origin_uid(&self) -> u64 {
    self.origin_uid
  }

  /// The table version.
  #[must_use]
  pub const fn version(&self) -> TableVersion {
    self.version
  }

  /// The entries in id order.
  #[must_use]
  pub fn entries(&self) -> &[T] {
    &self.entries
  }

  /// The entry of compressed id `index`.
  ///
  /// # Errors
  ///
  /// [`UnknownCompressionId`] for an id the table did not allocate (`DecompressionTable.scala:25-30`).
  pub fn get(&self, index: u16) -> Result<&T, UnknownCompressionId> {
    CompressionIndex::lookup(index, self.entries.len())
      .map(|position| &self.entries[position])
      .ok_or(UnknownCompressionId { index, allocated: self.entries.len() })
  }
}
