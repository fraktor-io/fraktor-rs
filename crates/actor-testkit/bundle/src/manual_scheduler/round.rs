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

//! One run of a registration.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::scheduler::RepeatControl;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

/// One run of a registration, which tells whether a repeat runs again.
///
/// It owns a function of the user, whose drop may panic. The panic stays
/// inside, so the scheduler drops one round after the other, and a callback
/// that fails goes while its own panic unwinds. Pekko leaves the `Runnable` of
/// an `Item` to the garbage collector
/// (`ExplicitlyTriggeredScheduler.scala:48-51`).
#[derive(Clone)]
pub(crate) struct Round(DropOneByOne<Option<Arc<dyn Fn() -> RepeatControl + Send + Sync>>>);

impl Round {
  pub(crate) fn new(run: impl Fn() -> RepeatControl + Send + Sync + 'static) -> Self {
    Self(DropOneByOne(Some(Arc::new(run))))
  }

  pub(crate) fn run(&self) -> RepeatControl {
    self.0.as_ref().map_or(RepeatControl::Stop, |run| run())
  }
}
