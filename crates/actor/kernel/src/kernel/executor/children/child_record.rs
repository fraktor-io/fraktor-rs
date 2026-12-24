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

//! One child's supervision record in its parent's table.

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel_domain::supervision::RestartHistory;

/// What a parent's table keeps of one child (Pekko's `ChildRestartStats`
/// together with the strategy the child was started under).
#[derive(Clone)]
pub(in super::super) struct ChildRecord {
  /// The child's handle, with its identifier and generation.
  pub(in super::super) child: ActorRef,
  /// The restarts the child has used, which the parent's decision reads
  /// and a granted restart adds to.
  pub(in super::super) history: RestartHistory,
  /// The strategy the child was started under, or `None` when it
  /// inherits the parent's.
  pub(in super::super) spawn_strategy: Option<SupervisorStrategy>,
}
