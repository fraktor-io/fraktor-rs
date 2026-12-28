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

//! Commands of the hot-swap actor.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

/// Protocol of [`hot_swap`](super::hot_swap). It stands for the classic `"foo"` and `"bar"`.
#[derive(Clone)]
pub enum MoodCommand {
  /// Makes the actor angry.
  Foo {
    /// Receives a reply only when the actor is angry already.
    reply_to: ActorRef<&'static str>,
  },
  /// Makes the actor happy.
  Bar {
    /// Receives a reply only when the actor is happy already.
    reply_to: ActorRef<&'static str>,
  },
}
