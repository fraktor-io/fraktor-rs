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

//! Why a parent refused to reserve a child name.

use crate::kernel::actor::actor_path::ActorPath;

/// Why [`super::ChildrenHub::reserve_child`] refused a child name.
#[derive(Debug, PartialEq, Eq)]
pub(in super::super) enum ReserveError {
  /// Another child or creation already holds the name (`ChildrenContainer.scala:147-148`).
  NameTaken(ActorPath),
  /// The parent is terminating or has terminated (`ChildrenContainer.scala:185-190, 217`).
  Terminating,
}
