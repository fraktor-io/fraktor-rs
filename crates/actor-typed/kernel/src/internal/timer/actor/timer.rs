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

//! One active timer of a typed actor.

use alloc::sync::Arc;

use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;

use crate::timer::TimerKey;

/// An active timer: its key, message, whether it repeats, its generation, the
/// claim that started it and the reservation that sends it.
///
/// Mirrors `TimerSchedulerImpl.Timer`.
pub(crate) struct ActorTimer<T> {
  pub(crate) key: TimerKey,
  pub(crate) msg: Arc<T>,
  pub(crate) repeat: bool,
  pub(crate) generation: u64,
  pub(crate) claim: u64,
  pub(crate) task: Option<Arc<dyn Cancellable>>,
}
