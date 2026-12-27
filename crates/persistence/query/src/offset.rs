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

//! Resume positions for tag queries.

use alloc::boxed::Box;
use core::{
  cmp::Ordering,
  hash::{Hash, Hasher},
  mem::discriminant,
};

use fraktor_persistence_domain::QueryCursor;
use fraktor_persistence_port::read_journal::{ReadJournalError, ReadJournalOffset};

/// Position immediately before the next event of interest.
#[derive(Clone, Debug, Default, Eq)]
pub enum Offset {
  /// Read from the beginning.
  #[default]
  NoOffset,
  /// Increasing numeric position.
  Sequence(u64),
  /// Version-one UUID in canonical hyphenated form.
  TimeBasedUuid(Box<str>),
  /// Backend-defined token with backend-defined ordering.
  Opaque(Box<str>),
}

fn timestamp_key(uuid: &str) -> Option<(u16, u16, u32, u64)> {
  let mut parts = uuid.split('-');
  let mut field = |size| {
    let part = parts.next()?;
    (part.len() == size && part.bytes().all(|b| b.is_ascii_hexdigit())).then(|| u64::from_str_radix(part, 16).ok())?
  };
  let low = field(8)? as u32;
  let mid = field(4)? as u16;
  let high = field(4)? as u16;
  let tail = (field(4)? << 48) | field(12)?;
  (parts.next().is_none() && QueryCursor::time_based((high >> 12) as u8)).then_some((high, mid, low, tail))
}

impl PartialEq for Offset {
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::NoOffset, Self::NoOffset) => true,
      | (Self::Sequence(a), Self::Sequence(b)) => a == b,
      | (Self::Opaque(a), Self::Opaque(b)) => a == b,
      | (Self::TimeBasedUuid(a), Self::TimeBasedUuid(b)) => a.eq_ignore_ascii_case(b),
      | _ => false,
    }
  }
}

impl Hash for Offset {
  fn hash<H: Hasher>(&self, state: &mut H) {
    discriminant(self).hash(state);
    match self {
      | Self::NoOffset => {},
      | Self::Sequence(n) => n.hash(state),
      | Self::Opaque(token) => token.hash(state),
      | Self::TimeBasedUuid(uuid) => timestamp_key(uuid).hash(state),
    }
  }
}

impl PartialOrd for Offset {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    match (self, other) {
      | _ if self == other => Some(Ordering::Equal),
      | (Self::Sequence(a), Self::Sequence(b)) => Some(a.cmp(b)),
      | (Self::TimeBasedUuid(a), Self::TimeBasedUuid(b)) => Some(timestamp_key(a)?.cmp(&timestamp_key(b)?)),
      | _ => None,
    }
  }
}

impl TryFrom<ReadJournalOffset> for Offset {
  type Error = ReadJournalError;
  fn try_from(raw: ReadJournalOffset) -> Result<Self, Self::Error> {
    Ok(match raw {
      | ReadJournalOffset::NoOffset => Self::NoOffset,
      | ReadJournalOffset::Sequence(n) => Self::Sequence(n),
      | ReadJournalOffset::TimeBasedUuid(s) if timestamp_key(&s).is_none() => {
        return Err(ReadJournalError::InvalidOffset("expected a version-one UUID".into()))
      },
      | ReadJournalOffset::TimeBasedUuid(s) => Self::TimeBasedUuid(s),
      | ReadJournalOffset::Opaque(s) => Self::Opaque(s),
    })
  }
}

impl From<Offset> for ReadJournalOffset {
  fn from(offset: Offset) -> Self {
    match offset {
      | Offset::NoOffset => Self::NoOffset,
      | Offset::Sequence(n) => Self::Sequence(n),
      | Offset::TimeBasedUuid(s) => Self::TimeBasedUuid(s),
      | Offset::Opaque(s) => Self::Opaque(s),
    }
  }
}
