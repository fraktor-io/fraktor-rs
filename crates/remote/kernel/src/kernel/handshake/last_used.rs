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

//! When an association was last used (`lastUsedTimestamp`, `ArteryTransport.scala:137`).

use core::fmt;

use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::LockFactory;

use crate::kernel::sync::{Arc, LockCell};

/// The timestamp that all copies of one association's state read and write, as Pekko's copies share
/// one `AtomicLong`. It is empty until the first use.
#[derive(Clone)]
pub(super) struct LastUsed(Arc<LockCell<Option<u64>>>);

impl LastUsed {
  pub(super) fn get(&self) -> Option<u64> {
    self.0.with(|nanos| *nanos)
  }

  pub(super) fn set(&self, now_nanos: u64) {
    self.0.with(|nanos| *nanos = Some(now_nanos));
  }

  pub(super) fn set_if_unused(&self, now_nanos: u64) {
    self.0.with(|nanos| {
      nanos.get_or_insert(now_nanos);
    });
  }
}

impl Default for LastUsed {
  fn default() -> Self {
    Self(Arc::new(LockCell::new(SpinLockFactory.new_lock(), None)))
  }
}

impl fmt::Debug for LastUsed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_tuple("LastUsed").field(&self.get()).finish()
  }
}

impl PartialEq for LastUsed {
  fn eq(&self, other: &Self) -> bool {
    self.get() == other.get()
  }
}

impl Eq for LastUsed {}
