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

//! Control messages handled by [`StreamSupervisorActor`](super::StreamSupervisorActor)
//! (`StreamSupervisor.{Materialize, GetChildren, StopChildren}`, `ActorMaterializerImpl.scala:205-221`).

use alloc::{boxed::Box, string::String};

use fraktor_actor_kernel::kernel::actor::Props;

/// Control messages handled by [`StreamSupervisorActor`](super::StreamSupervisorActor).
#[derive(Clone)]
pub enum StreamSupervisorCommand {
  /// Spawns a child actor with `props` and `name` under the supervisor and replies to `sender()`
  /// with its [`ActorRef`](fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef).
  Materialize {
    /// Recipe for the child actor.
    props: Box<Props>,
    /// Name for the child actor.
    name: String,
  },
  /// Queries the supervisor's live child actors, replying with
  /// [`StreamSupervisorReply::Children`](super::StreamSupervisorReply::Children).
  GetChildren,
  /// Stops every live child actor of the supervisor, replying with
  /// [`StreamSupervisorReply::StoppedChildren`](super::StreamSupervisorReply::StoppedChildren).
  StopChildren,
}
