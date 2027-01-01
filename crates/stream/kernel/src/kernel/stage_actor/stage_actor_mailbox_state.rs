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

//! The queue and election state of a stage actor's lazy dispatch.

use alloc::collections::VecDeque;

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, drop_one_by_one::DropOneByOne, message::Message};
use fraktor_stream_domain::actor_interop::StageActorDispatch;

/// The messages waiting for the drain and the `IDLE` / `SCHEDULED` / `STOPPED` state.
pub(crate) struct StageActorMailboxState {
  pub(crate) dispatch: StageActorDispatch,
  pub(crate) queue: DropOneByOne<VecDeque<(ActorRef, Message)>>,
}
