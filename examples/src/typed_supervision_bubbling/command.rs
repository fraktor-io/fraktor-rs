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

//! Protocol shared by every actor of the typed supervision bubbling example.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

/// A command the boss forwards down to the worker.
pub enum Command {
  /// Fail the worker with an I/O error.
  Fail,
  /// Ask the worker to send `message` back to `reply_to`.
  Hello {
    /// The text the worker sends back.
    message: &'static str,
    /// Where the worker sends it.
    reply_to: ActorRef<&'static str>,
  },
}
