// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The id of the extension that holds the system's poller actor.

use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem,
  extension::{ExtensionError, ExtensionId},
};

use crate::internal::adapter::pipe::PipeToSelfPoller;

/// Identifies [`PipeToSelfPoller`], one per system.
pub(crate) struct PipeToSelfPollerId;

impl ExtensionId for PipeToSelfPollerId {
  type Ext = PipeToSelfPoller;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<PipeToSelfPoller, ExtensionError> {
    Ok(PipeToSelfPoller::start(&system.downgrade()))
  }
}
