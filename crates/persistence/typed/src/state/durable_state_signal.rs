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

//! Lifecycle notifications of a state-sourced aggregate (`DurableStateSignal.scala:26-39`).

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

/// What the signal handler learns about the recovery of the state.
#[derive(Clone, Debug)]
pub enum DurableStateSignal {
  /// The store returned the state, and the aggregate is about to handle commands.
  RecoveryCompleted,
  /// The store failed or did not answer in time. The actor fails right after this signal.
  RecoveryFailed(ActorError),
}
