// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The reason of a coordinated shutdown that `ActorSystem::terminate` runs.

use crate::kernel::actor::actor_system::coordinated_shutdown::Reason;

/// The reason of a shutdown that terminating the actor system started.
///
/// Mirrors `CoordinatedShutdown.ActorSystemTerminateReason`
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:131`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct ActorSystemTerminateReason;

impl Reason for ActorSystemTerminateReason {}
