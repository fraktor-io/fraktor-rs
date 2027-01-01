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

//! The inbound tables of one peer and one kind (`InboundCompression`,
//! `InboundCompressions.scala:383-592`).

use alloc::{collections::VecDeque, vec::Vec};
use core::mem::replace;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_remote_domain::compression_table::{InboundTableVersions, TableSlot, TableVersion};

use super::{DecompressionTable, UnknownCompressionId};

/// Decompresses the frames of one peer UID: the active table, the old tables kept for frames in
/// flight, and the advertised next table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InboundCompression<T> {
  origin_uid: u64,
  versions: InboundTableVersions,
  active: DropOneByOne<Vec<T>>,
  old: VecDeque<DropOneByOne<Vec<T>>>,
  next: Option<DropOneByOne<Vec<T>>>,
}

impl<T: Clone> InboundCompression<T> {
  /// `Tables.empty` for `origin_uid`.
  #[must_use]
  pub const fn new(origin_uid: u64) -> Self {
    Self {
      origin_uid,
      versions: InboundTableVersions::new(),
      active: DropOneByOne(Vec::new()),
      old: VecDeque::new(),
      next: None,
    }
  }

  /// The peer UID the tables belong to.
  #[must_use]
  pub const fn origin_uid(&self) -> u64 {
    self.origin_uid
  }

  /// The table versions.
  #[must_use]
  pub const fn versions(&self) -> &InboundTableVersions {
    &self.versions
  }

  /// The active table.
  #[must_use]
  pub fn active(&self) -> DecompressionTable<T> {
    DecompressionTable::new(self.origin_uid, self.versions.active(), self.active.0.clone())
  }

  /// The old tables, most recent first.
  #[must_use]
  pub fn old(&self) -> Vec<DecompressionTable<T>> {
    self
      .versions
      .old_versions()
      .iter()
      .zip(&self.old)
      .map(|(version, entries)| DecompressionTable::new(self.origin_uid, *version, entries.0.clone()))
      .collect()
  }

  /// The advertised table waiting for its acknowledgement.
  #[must_use]
  pub fn advertised(&self) -> Option<DecompressionTable<T>> {
    self
      .next
      .as_ref()
      .map(|entries| DecompressionTable::new(self.origin_uid, self.versions.next_version(), entries.0.clone()))
  }

  /// Advertises `entries` as the next table and returns its version; `None` while another
  /// advertisement is in progress.
  pub fn advertise(&mut self, entries: Vec<T>) -> Option<TableVersion> {
    let versions = self.versions.start_advertisement()?;
    self.versions = versions;
    self.next = Some(DropOneByOne(entries));
    Some(versions.next_version())
  }

  /// The peer acknowledged `version` (`confirmAdvertisement`).
  pub fn confirm(&mut self, version: TableVersion) {
    let versions = self.versions.confirm(version);
    self.adopt(versions);
  }

  /// The advertisement timer fired; returns whether the advertisement is to be resent.
  pub fn on_resend_tick(&mut self) -> bool {
    let versions = self.versions.on_resend_tick();
    let resend = versions.is_advertising();
    self.adopt(versions);
    resend
  }

  /// The entry of compressed id `index` in table `version` of a frame from `origin_uid`
  /// (`decompressInternal`); frames of another UID or of an unknown or disabled version resolve
  /// to nothing.
  ///
  /// # Errors
  ///
  /// [`UnknownCompressionId`] for an id a known table did not allocate: Pekko's `get` throws
  /// (`DecompressionTable.scala:25-30`, `InboundCompressions.scala:438-442`).
  pub fn decompress(
    &mut self,
    origin_uid: u64,
    version: Option<TableVersion>,
    index: u16,
  ) -> Result<Option<T>, UnknownCompressionId> {
    let Some(version) = version.filter(|_| origin_uid == self.origin_uid) else {
      return Ok(None);
    };
    let (versions, slot) = self.versions.resolve(version);
    self.adopt(versions);
    let entries = match slot {
      | Some(TableSlot::Active) => &self.active,
      | Some(TableSlot::Old(position)) => match self.old.get(position as usize) {
        | Some(entries) => entries,
        | None => return Ok(None),
      },
      | None => return Ok(None),
    };
    entries.get(index as usize).cloned().map(Some).ok_or(UnknownCompressionId { index, allocated: entries.len() })
  }

  fn adopt(&mut self, versions: InboundTableVersions) {
    if versions.active() != self.versions.active() {
      let previous = replace(&mut self.active, self.next.take().unwrap_or_default());
      self.old.push_front(previous);
      self.old.truncate(InboundTableVersions::KEEP_OLD_TABLES as usize);
    }
    self.versions = versions;
  }
}
