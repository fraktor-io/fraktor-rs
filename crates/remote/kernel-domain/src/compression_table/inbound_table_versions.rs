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

//! The versions of one peer's inbound decompression tables (`InboundCompression.Tables`,
//! `InboundCompressions.scala:305-374,422-487,523-592`).

use super::{TableSlot, TableVersion};

/// The active table, at most [`Self::KEEP_OLD_TABLES`] old tables, and the advertisement in
/// progress of one peer and one table kind. The next table's version always follows the active
/// one, so versions stay cyclic by construction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InboundTableVersions {
  active: TableVersion,
  old: [TableVersion; 3],
  old_count: u8,
  advertising: bool,
  resends: u8,
}

impl InboundTableVersions {
  /// `KeepOldTablesNumber`.
  pub const KEEP_OLD_TABLES: u8 = 3;
  /// `maxResendCount`.
  pub const MAX_RESENDS: u8 = 3;

  /// `Tables.empty`: the empty table `0` is active and nothing is advertised.
  #[must_use]
  pub const fn new() -> Self {
    Self { active: TableVersion::FIRST, old: [TableVersion::FIRST; 3], old_count: 0, advertising: false, resends: 0 }
  }

  /// The active version.
  #[must_use]
  pub const fn active(&self) -> TableVersion {
    self.active
  }

  /// The version of the next table, which an advertisement offers.
  #[must_use]
  pub const fn next_version(&self) -> TableVersion {
    self.active.next()
  }

  /// The retained old versions, most recent first.
  #[must_use]
  pub fn old_versions(&self) -> &[TableVersion] {
    &self.old[..self.old_count as usize]
  }

  /// Whether an advertisement waits for its acknowledgement.
  #[must_use]
  pub const fn is_advertising(&self) -> bool {
    self.advertising
  }

  /// How often the advertisement in progress was resent.
  #[must_use]
  pub const fn resends(&self) -> u8 {
    self.resends
  }

  /// Starts advertising the next table; `None` while another advertisement is in progress.
  #[must_use]
  pub const fn start_advertisement(self) -> Option<Self> {
    if self.advertising {
      return None;
    }
    Some(Self { advertising: true, resends: 0, ..self })
  }

  /// `startUsingNextTable`: the next table becomes active and the active one the newest old one.
  #[must_use]
  pub const fn promote(self) -> Self {
    let old_count = if self.old_count < Self::KEEP_OLD_TABLES { self.old_count + 1 } else { Self::KEEP_OLD_TABLES };
    Self {
      active: self.active.next(),
      old: [self.active, self.old[0], self.old[1]],
      old_count,
      advertising: false,
      resends: 0,
    }
  }

  /// `confirmAdvertisement`: an acknowledgement of the advertised version promotes it; any other
  /// version leaves the tables as they are.
  #[must_use]
  pub fn confirm(self, version: TableVersion) -> Self {
    if self.advertising && version == self.next_version() {
      self.promote()
    } else {
      self
    }
  }

  /// The advertisement timer fired: resend up to [`Self::MAX_RESENDS`] times, then give up and
  /// use the next table anyway (`gaveUp = true`).
  #[must_use]
  pub const fn on_resend_tick(self) -> Self {
    if !self.advertising {
      return self;
    }
    if self.resends < Self::MAX_RESENDS {
      Self { resends: self.resends + 1, ..self }
    } else {
      self.promote()
    }
  }

  /// `selectTable`: the active table or a retained old one.
  #[must_use]
  pub fn select(&self, version: TableVersion) -> Option<TableSlot> {
    if self.active == version {
      return Some(TableSlot::Active);
    }
    let mut index: u8 = 0;
    while index < self.old_count {
      if self.old[index as usize] == version {
        return Some(TableSlot::Old(index));
      }
      index += 1;
    }
    None
  }

  /// `decompressInternal`: a frame of the advertised version that arrives before its
  /// acknowledgement promotes the next table first (`InboundCompressions.scala:444-451`).
  #[must_use]
  pub fn resolve(self, version: TableVersion) -> (Self, Option<TableSlot>) {
    match self.select(version) {
      | Some(slot) => (self, Some(slot)),
      | None => {
        if self.advertising && version == self.next_version() {
          (self.promote(), Some(TableSlot::Active))
        } else {
          (self, None)
        }
      },
    }
  }
}

impl Default for InboundTableVersions {
  fn default() -> Self {
    Self::new()
  }
}
