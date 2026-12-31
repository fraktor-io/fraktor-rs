// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Values of a user that write down when they are released, and whose destructor can panic.

use std::{
  collections::BTreeSet,
  error::Error,
  fmt,
  sync::{Arc, Mutex, MutexGuard},
  thread,
};

use fraktor_stream_kernel::kernel::error::StreamError;
use serde::{Deserialize, Serialize};

/// The text of the panic of a destructor.
pub(crate) const DESTRUCTOR: &str = "the destructor of a user value";

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
pub(crate) enum Value {
  First,
  Second,
  Third,
}

pub(crate) const VALUES: [Value; 3] = [Value::First, Value::Second, Value::Third];

/// The number of a value that nobody watches.
pub(crate) const PLAIN: u32 = 4;

/// What a destructor does that would panic while another panic unwinds.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Meeting {
  /// It panics, which aborts the process.
  Aborts,
  /// It only counts the meeting, so that the process goes on.
  Counted,
}

#[derive(Default)]
pub(crate) struct Record {
  pub(crate) released: BTreeSet<Value>,
  pub(crate) panicked: BTreeSet<Value>,
  /// The destructors that would have panicked while another panic was unwinding.
  pub(crate) met: usize,
}

/// Hands the values out and keeps what their destructors write down.
#[derive(Clone)]
pub(crate) struct Journal {
  brittle: Arc<BTreeSet<Value>>,
  meeting: Meeting,
  record: Arc<Mutex<Record>>,
}

impl Journal {
  /// The destructors of `brittle` panic.
  pub(crate) fn new(brittle: impl IntoIterator<Item = Value>, meeting: Meeting) -> Self {
    Self { brittle: Arc::new(brittle.into_iter().collect()), meeting, record: Arc::default() }
  }

  pub(crate) fn record(&self) -> MutexGuard<'_, Record> {
    self.record.lock().expect("record")
  }

  pub(crate) fn value(&self, value: Value) -> Brittle {
    Brittle(Some(Arc::new(Mark { value, journal: self.clone() })))
  }

  /// The value with the number `number`, from 1. Every other number gets one that nobody watches.
  pub(crate) fn numbered(&self, number: u32) -> Brittle {
    let index = usize::try_from(number).expect("a small number").checked_sub(1);
    index.and_then(|index| VALUES.get(index)).map_or(Brittle::PLAIN, |value| self.value(*value))
  }

  /// An error of the user that holds the value.
  pub(crate) fn error(&self, value: Value) -> StreamError {
    StreamError::from_error(BrittleError(self.value(value)))
  }
}

struct Mark {
  value: Value,
  journal: Journal,
}

impl Drop for Mark {
  fn drop(&mut self) {
    let brittle = self.journal.brittle.contains(&self.value);
    let meets = brittle && thread::panicking();
    {
      let mut record = self.journal.record();
      assert!(record.released.insert(self.value), "{:?} is released twice", self.value);
      if brittle {
        record.panicked.insert(self.value);
      }
      record.met += usize::from(meets);
    }
    assert!(!brittle || (meets && self.journal.meeting == Meeting::Counted), "{DESTRUCTOR}");
  }
}

/// A value of the user. Its last clone releases it.
#[derive(Clone)]
pub(crate) struct Brittle(Option<Arc<Mark>>);

impl Brittle {
  /// A value that nobody watches.
  pub(crate) const PLAIN: Self = Self(None);
}

impl fmt::Debug for Brittle {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{:?}", self.0.as_ref().map(|mark| mark.value))
  }
}

#[derive(Debug)]
struct BrittleError(Brittle);

impl fmt::Display for BrittleError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "an error with {:?}", self.0)
  }
}

impl Error for BrittleError {}
