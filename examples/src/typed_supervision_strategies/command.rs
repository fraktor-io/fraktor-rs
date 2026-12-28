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

//! Protocol of the counter in the typed supervision strategies example.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

/// A command the counter handles.
pub enum Command {
  /// Add the amount. A negative amount fails the counter.
  Increment(i32),
  /// Send the current count to the reference.
  Read(ActorRef<u64>),
  /// Fail the counter with an I/O error.
  Fail,
}
