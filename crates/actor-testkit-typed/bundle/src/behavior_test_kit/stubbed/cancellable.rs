// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Stubbed `Cancellable` returned by `StubbedActorContext::schedule_once`.

use std::sync::atomic::{AtomicBool, Ordering};

use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;

/// Idempotent `Cancellable` backed by an `AtomicBool`.
///
/// Mirrors `StubbedActorContext.scheduleOnce` (`StubbedActorContext.scala:163-167`).
pub(crate) struct StubbedCancellable {
  cancelled: AtomicBool,
}

impl StubbedCancellable {
  /// Creates an uncancelled handle.
  pub(crate) fn new() -> Self {
    Self { cancelled: AtomicBool::new(false) }
  }
}

impl Cancellable for StubbedCancellable {
  fn cancel(&self) -> bool {
    self.cancelled.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok()
  }

  fn is_cancelled(&self) -> bool {
    self.cancelled.load(Ordering::Acquire)
  }
}
