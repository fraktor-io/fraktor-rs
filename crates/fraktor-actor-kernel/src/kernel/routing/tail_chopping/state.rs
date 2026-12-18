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

//! Mutable state guarded by [`TailChoppingRequest`](super::TailChoppingRequest).

use fraktor_actor_kernel_domain::routing::TailChoppingSchedule;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::executor::ScatterGatherTimeoutKey;

/// State held under the lock of a single tail-chopping request.
pub(crate) struct TailChoppingState {
  pub(crate) schedule: TailChoppingSchedule,
  pub(crate) sender: Option<ActorRef>,
  pub(crate) within_key: Option<ScatterGatherTimeoutKey>,
  pub(crate) interval_key: Option<(u64, ScatterGatherTimeoutKey)>,
  pub(crate) interval_gen: u64,
}

impl TailChoppingState {
  pub(crate) fn new(routee_count: usize, sender: ActorRef) -> Self {
    Self {
      schedule: TailChoppingSchedule::new(routee_count),
      sender: Some(sender),
      within_key: None,
      interval_key: None,
      interval_gen: 0,
    }
  }
}
