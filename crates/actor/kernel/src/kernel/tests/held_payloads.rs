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

//! Message payloads that show a test how long something holds them.

use alloc::collections::BTreeSet;
use alloc::vec::Vec;

use spin::Mutex;

use crate::kernel::sync::{Arc, Weak};

/// A payload made by [`HeldPayloads`].
pub(crate) struct Held<T>(Arc<T>);

impl<T> Held<T> {
  pub(crate) fn value(&self) -> &T {
    &self.0
  }
}

/// Makes payloads and tells which of them still exist.
///
/// A scheduler holds the message of a timer until it has sent it or the timer
/// is cancelled. So a test sees from the outside which timers are reserved.
#[derive(Clone)]
pub(crate) struct HeldPayloads<T>(Arc<Mutex<Vec<Weak<T>>>>);

impl<T> Default for HeldPayloads<T> {
  fn default() -> Self {
    Self(Arc::new(Mutex::new(Vec::new())))
  }
}

impl<T: Clone + Ord> HeldPayloads<T> {
  pub(crate) fn make(&self, value: T) -> Held<T> {
    let payload = Arc::new(value);
    self.0.lock().push(Arc::downgrade(&payload));
    Held(payload)
  }

  pub(crate) fn still_held(&self) -> BTreeSet<T> {
    self.0.lock().iter().filter_map(Weak::upgrade).map(|payload| T::clone(&payload)).collect()
  }
}
