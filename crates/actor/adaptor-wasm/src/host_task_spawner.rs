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

//! The task spawner of the single host thread.

use std::{convert::Infallible, future::Future};

use fraktor_actor_port::TaskSpawner;

use crate::HostTaskJoin;

/// Runs blocking work in place: the host thread has no workers to keep free.
///
/// Its join yields to the host once before it completes, so a driver awaiting
/// it returns control to the host's event loop after every turn.
pub struct HostTaskSpawner;

impl TaskSpawner for HostTaskSpawner {
  type Error = Infallible;
  type Join<T: Send + 'static> = HostTaskJoin<T>;

  fn spawn<T: Send + 'static>(&self, task: impl Future<Output = T> + Send + 'static) -> Self::Join<T> {
    HostTaskJoin::Task(Box::pin(task))
  }

  fn spawn_blocking<T: Send + 'static>(&self, work: impl FnOnce() -> T + Send + 'static) -> Self::Join<T> {
    HostTaskJoin::Done { output: Some(work()), yielded: false }
  }

  fn detached_dropper<T: Send + 'static>(&self) -> impl FnOnce(T) + Send + 'static + use<T> {
    drop
  }
}
