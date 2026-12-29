// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use std::panic::{catch_unwind, UnwindSafe};
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, setup::ActorSystemSetup};

pub fn start(name: &str, setup: ActorSystemSetup) -> ActorSystem {
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

pub fn startup_failure(start: impl FnOnce() -> ActorSystem + UnwindSafe) -> String {
  let failure = match catch_unwind(start) {
    | Ok(_) => panic!("the actor system started"),
    | Err(failure) => failure,
  };
  failure.downcast::<String>().map(|value| *value).expect("actor system startup panic message")
}
