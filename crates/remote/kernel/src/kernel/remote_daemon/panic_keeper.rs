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

//! Steps of which none keeps the others from running.

use fraktor_actor_port::{execution_host, PanicPayload};

/// Runs steps that call others, and keeps the first panic for the caller.
#[derive(Default)]
pub(super) struct PanicKeeper {
  first: Option<PanicPayload>,
}

impl PanicKeeper {
  pub(super) fn run(&mut self, step: impl FnOnce()) {
    let mut step = Some(step);
    let outcome = execution_host().catch(&mut || {
      if let Some(step) = step.take() {
        step();
      }
    });
    if let Err(payload) = outcome {
      self.first.get_or_insert(payload);
    }
  }

  /// Raises the panic that a step ended with. To be called without a lock, once every step has run.
  pub(super) fn resume(self) {
    if let Some(payload) = self.first {
      execution_host().resume(payload);
    }
  }
}
