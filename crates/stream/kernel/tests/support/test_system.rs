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

//! The actor system and stream supervisor the actor interop tests run in.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, setup::ActorSystemSetup};
use fraktor_stream_kernel::kernel::stage_actor::StreamSupervisor;

/// Starts an actor system on the standard library's threads and the stream supervisor of its materializer.
pub(crate) struct TestSystem;

impl TestSystem {
  pub(crate) fn start(name: &str) -> (ActorSystem, StreamSupervisor) {
    let system = ActorSystem::new(name, Arc::new(ChannelBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    (system, supervisor)
  }

  #[allow(dead_code, reason = "used by stage_error_log_spec and other setup-configured tests")]
  pub(crate) fn start_with_setup(name: &str, setup: ActorSystemSetup) -> (ActorSystem, StreamSupervisor) {
    let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    (system, supervisor)
  }
}
