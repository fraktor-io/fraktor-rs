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

//! The outbound table of one association and one kind (`OutboundCompressions.scala`,
//! `ArteryTransport.scala:528-578`).

use core::borrow::Borrow;

use fraktor_remote_kernel_domain::compression_table::TableVersion;

use super::CompressionTable;

/// Compresses outbound references with the table the peer advertised last.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundCompression<T> {
  table: CompressionTable<T>,
  installing: Option<CompressionTable<T>>,
  acked: Option<TableVersion>,
}

impl<T: PartialEq> OutboundCompression<T> {
  /// The empty table `0` for the peer `origin_uid`.
  #[must_use]
  pub const fn new(origin_uid: u64) -> Self {
    Self { table: CompressionTable::empty(origin_uid), installing: None, acked: None }
  }

  /// The table in use.
  #[must_use]
  pub const fn table(&self) -> &CompressionTable<T> {
    &self.table
  }

  /// The advertised table being installed.
  #[must_use]
  pub const fn installing(&self) -> Option<&CompressionTable<T>> {
    self.installing.as_ref()
  }

  /// The version acknowledged last.
  #[must_use]
  pub const fn acked(&self) -> Option<TableVersion> {
    self.acked
  }

  /// A peer advertised `table`; it is installed only when it was built for `local_uid`
  /// (`table.originUid == localAddress.uid`). Returns whether the install started.
  pub fn begin_install(&mut self, table: CompressionTable<T>, local_uid: u64) -> bool {
    if self.installing.is_some() || table.origin_uid() != local_uid {
      return false;
    }
    self.installing = Some(table);
    self.acked = None;
    true
  }

  /// The install finished; the new table is used and its version acknowledged.
  pub fn finish_install(&mut self) -> Option<TableVersion> {
    let table = self.installing.take()?;
    let version = table.version();
    self.table = table;
    self.acked = Some(version);
    Some(version)
  }

  /// The table version and the compressed id of `entry`, from one snapshot of the table in use.
  #[must_use]
  pub fn compress<Q>(&self, entry: &Q) -> (TableVersion, Option<u32>)
  where
    T: Borrow<Q>,
    Q: PartialEq + ?Sized,
  {
    (self.table.version(), self.table.compress(entry))
  }
}
