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

//! Queries for the changes of durable states.

use fraktor_stream_kernel::kernel::dsl::Source;

use crate::{
  read_journal::{changes, Pages},
  DurableStateChange, Offset, ReadJournal,
};

/// Reads the most recent change of each durable state with a tag, in offset order.
///
/// `offset` is [`Offset::NoOffset`] or the offset of a change that this query has returned. The stream
/// starts strictly after it.
pub trait DurableStateStoreQuery: ReadJournal {
  /// Reads the changes that are stored when the first page is read, and completes.
  ///
  /// A state that changes again before its row is read may be missing. Its new change follows the last
  /// offset of this stream, so the next query returns it.
  fn current_changes(&self, tag: &str, offset: Offset) -> Source<DurableStateChange>;

  /// Follows the changes and never completes.
  ///
  /// Several changes of one state in quick succession may yield the last one only.
  fn changes(&self, tag: &str, offset: Offset) -> Source<DurableStateChange>;
}

impl<P: Pages> DurableStateStoreQuery for P {
  fn current_changes(&self, tag: &str, offset: Offset) -> Source<DurableStateChange> {
    changes(self.clone(), false, tag.into(), offset)
  }

  fn changes(&self, tag: &str, offset: Offset) -> Source<DurableStateChange> {
    changes(self.clone(), true, tag.into(), offset)
  }
}
