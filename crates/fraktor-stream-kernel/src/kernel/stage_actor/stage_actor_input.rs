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

//! One message to an eager stage actor (`getEagerStageActor`, `GraphStage.scala:1609-1617`).

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};

/// A `(sender, message)` pair an eager stage actor delivers through its async callback.
pub(crate) struct StageActorInput {
  pub(crate) sender: ActorRef,
  pub(crate) message: Message,
}
