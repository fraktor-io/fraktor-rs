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

//! Protocol of the child counter in the typed supervision lifecycle example.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

/// A command the child counter handles.
pub enum ChildCommand {
  /// Add one to the count.
  Increment,
  /// Send the current count to the reference.
  Read(ActorRef<u64>),
}
