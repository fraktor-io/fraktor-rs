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

//! The outbound dictionary of a table version (`CompressionTable.scala`).

use alloc::vec::Vec;
use core::borrow::Borrow;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_remote_domain::compression_table::{CompressionIndex, TableVersion};

use super::DecompressionTable;

/// Maps entries to their compressed ids for one table version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompressionTable<T> {
  origin_uid: u64,
  version: TableVersion,
  dictionary: DropOneByOne<Vec<(T, u32)>>,
}

impl<T: PartialEq> CompressionTable<T> {
  /// The table `version` of `origin_uid`.
  #[must_use]
  pub const fn new(origin_uid: u64, version: TableVersion, dictionary: Vec<(T, u32)>) -> Self {
    Self { origin_uid, version, dictionary: DropOneByOne(dictionary) }
  }

  /// The empty table `0`.
  #[must_use]
  pub const fn empty(origin_uid: u64) -> Self {
    Self::new(origin_uid, TableVersion::FIRST, Vec::new())
  }

  /// The UID of the system the table was built for.
  #[must_use]
  pub const fn origin_uid(&self) -> u64 {
    self.origin_uid
  }

  /// The table version.
  #[must_use]
  pub const fn version(&self) -> TableVersion {
    self.version
  }

  /// The entries with their compressed ids.
  #[must_use]
  pub fn dictionary(&self) -> &[(T, u32)] {
    &self.dictionary
  }

  /// The compressed id of `entry`, if the table holds it.
  #[must_use]
  pub fn compress<Q>(&self, entry: &Q) -> Option<u32>
  where
    T: Borrow<Q>,
    Q: PartialEq + ?Sized,
  {
    self.dictionary.iter().find(|(known, _)| known.borrow() == entry).map(|(_, id)| *id)
  }

  /// The decompression table (`invert`).
  ///
  /// # Panics
  ///
  /// When the ids do not start at `0` or have a gap: the table is built locally
  /// (`InboundCompressions.scala:532`), so `CompressionTable.scala:50-60` checks it with
  /// `require` as a precondition.
  #[must_use]
  pub fn invert(self) -> DecompressionTable<T> {
    let mut dictionary = self.dictionary;
    dictionary.sort_by_key(|(_, id)| *id);
    let ids: Vec<u32> = dictionary.iter().map(|(_, id)| *id).collect();
    if let Some(lowest) = ids.first().copied() {
      assert!(lowest == 0, "Compression table should start allocating from 0, yet lowest allocated id was {lowest}");
    }
    assert!(
      CompressionIndex::is_gapless(&ids),
      "Given compression map does not seem to be gap-less and starting from zero"
    );
    let entries = dictionary.into_iter().map(|(entry, _)| entry).collect();
    DecompressionTable::new(self.origin_uid, self.version, entries)
  }
}
