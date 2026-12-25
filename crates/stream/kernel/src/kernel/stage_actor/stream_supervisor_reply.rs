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

//! Replies sent by `StreamSupervisorActor`
//! (`StreamSupervisor.{ChildrenSnapshots, Children, StoppedChildren}`, `ActorMaterializerImpl.scala:210-221`).

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

use crate::kernel::materializer::StreamSnapshot;

/// Replies sent by `StreamSupervisorActor`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamSupervisorReply {
  /// Live child actors of the supervisor (excluding function references), ordered by name.
  Children(Vec<ActorRef>),
  /// Snapshots of the running streams, the last answer first.
  ChildrenSnapshots(Vec<StreamSnapshot>),
  /// Confirmation that stop has been requested for all live child actors.
  StoppedChildren,
}
