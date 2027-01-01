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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What the reports of the sends that a start makes up for let through.

use core::cell::Cell;

use fraktor_actor_port::PanicPayload;

use crate::kernel::{
  drop_one_by_one::DropOneByOne,
  execution_host::{catch_unwind, ignore_unwind},
};

/// Keeps the first panic of some steps until the start of an actor is over.
///
/// `point` starts the cell first, and `replaceWith` then sends it what has waited
/// (`RepointableActorRef.scala:129-131,224-250`). A log handler that panics at the report of such
/// a send so fails whoever starts the actor, but the actor has started. Here some of these sends
/// come before the start and some of them within it.
#[derive(Default)]
pub(in super::super) struct FirstPanic(Cell<DropOneByOne<Option<PanicPayload>>>);

impl FirstPanic {
  /// Runs `step`, and keeps what it panics with unless an earlier step has panicked.
  pub(in super::super) fn keep(&self, step: impl FnOnce()) {
    if let Err(payload) = catch_unwind(step) {
      self.put(payload);
    }
  }

  /// Keeps `payload`, which a step panicked with, unless an earlier step has panicked.
  pub(in super::super) fn put(&self, payload: PanicPayload) {
    let mut kept = self.0.take();
    if kept.is_some() {
      ignore_unwind(|| drop(payload));
    } else {
      *kept = Some(payload);
    }
    self.0.set(kept);
  }

  /// Returns the panic, if there was one.
  pub(in super::super) fn take(&self) -> Option<PanicPayload> {
    self.0.take().take()
  }
}
