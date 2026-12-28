// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What the parent reports in the typed supervision lifecycle example.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::ChildCommand;

/// A lifecycle event of the parent.
#[derive(Debug, PartialEq, Eq)]
pub enum ParentEvent {
  /// The parent's behavior started with this child.
  Started(ActorRef<ChildCommand>),
  /// The parent received `PreRestart`.
  PreRestart,
  /// The parent received `PostStop`.
  PostStop,
}
