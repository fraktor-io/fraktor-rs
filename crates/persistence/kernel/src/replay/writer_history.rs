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

//! Which writer the events of a replay come from.

use alloc::{borrow::ToOwned, collections::VecDeque, string::String};
use core::mem;

use super::Admission;

/// The writers of the events that a replay has shown so far
/// (`ReplayFilter.scala:75-77,92-150`).
#[derive(Clone, Debug)]
pub(crate) struct WriterHistory {
  /// Empty before the first event and while events carry no writer.
  writer: String,
  sequence_nr: u64,
  /// Replaced writers, the one replaced first at the front.
  old_writers: VecDeque<String>,
  max_old_writers: usize,
}

impl WriterHistory {
  /// Creates the history before the first event, which remembers
  /// `max_old_writers` replaced writers.
  pub(crate) const fn new(max_old_writers: usize) -> Self {
    Self { writer: String::new(), sequence_nr: 0, old_writers: VecDeque::new(), max_old_writers }
  }

  /// Returns the writer of the last valid event.
  pub(crate) fn writer(&self) -> &str {
    &self.writer
  }

  /// Returns the sequence number of the last valid event.
  pub(crate) const fn sequence_nr(&self) -> u64 {
    self.sequence_nr
  }

  /// Judges the next event of the replay, and takes it over when it is valid.
  pub(crate) fn admit(&mut self, writer: &str, sequence_nr: u64) -> Admission {
    if writer == self.writer {
      // Several events may have one number, because an adapter can make several of one.
      if sequence_nr < self.sequence_nr {
        return Admission::WentBack;
      }
      self.sequence_nr = sequence_nr;
      return Admission::SameWriter;
    }
    if self.old_writers.iter().any(|old| old == writer) {
      return Admission::OldWriter;
    }
    let replaced = mem::replace(&mut self.writer, writer.to_owned());
    if !replaced.is_empty() {
      self.old_writers.push_back(replaced);
    }
    if self.old_writers.len() > self.max_old_writers {
      self.old_writers.pop_front();
    }
    self.sequence_nr = sequence_nr;
    Admission::NewWriter
  }
}
