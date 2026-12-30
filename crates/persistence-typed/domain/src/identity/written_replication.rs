// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The three parts of a written replication id (`ReplicationId.scala:18-22`).

use super::text_scan::{length_without_last_separators, separator_index};

/// Where the parts of a replication id are in its text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WrittenReplication {
  /// Position of the separator that ends the type name.
  pub(super) first: usize,
  /// Position of the separator that ends the entity id.
  pub(super) second: usize,
  /// End of the replica id.
  pub(super) end: usize,
}

impl WrittenReplication {
  /// Finds the parts of `id`, or `None` when it does not split into three. The separators at the end
  /// do not count, because `String.split` drops the empty pieces there.
  pub(super) const fn of(id: &[u8]) -> Option<Self> {
    let end = length_without_last_separators(id);
    let first = separator_index(id, 0);
    if first >= end {
      return None;
    }
    let second = separator_index(id, first + 1);
    if second >= end {
      return None;
    }
    if separator_index(id, second + 1) < end {
      return None;
    }
    Some(Self { first, second, end })
  }
}
