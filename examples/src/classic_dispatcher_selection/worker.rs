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

//! An actor that reports the thread it handled a message on.

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext},
  message::Message,
};

use super::{report_worker, WorkerReport};

/// Reports its own name and thread to every `WorkerReport` it receives.
pub struct Worker {
  name: &'static str,
}

impl Worker {
  /// Creates a worker that reports under `name`.
  #[must_use]
  pub const fn new(name: &'static str) -> Self {
    Self { name }
  }
}

impl Actor for Worker {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<WorkerReport>() {
      | Some(report) => report_worker(report, self.name),
      | None => ctx.unhandled(message),
    }
    Ok(())
  }
}
