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

//! Regression tests for [`ActorSystem`] startup initialization state.

use alloc::string::ToString;

use crate::kernel::{
  actor::{
    actor_system::ActorSystem,
    extension::ExtensionStartup,
    setup::{ActorProtocol, ActorSystemSetup, BootstrapSetup},
  },
  sync::Arc,
  tests::ChannelBoundary,
};

#[test]
fn default_protocol_is_fraktor_and_bootstrap_setup_overrides_to_pekko() {
  let default_system = ActorSystem::new("DefaultProtocol", Arc::new(ChannelBoundary::new()));
  assert_eq!(default_system.guardian().path().root().address().protocol(), "fraktor");
  assert_eq!(default_system.guardian().path().to_string(), "fraktor://DefaultProtocol/user");

  let pekko_setup = ActorSystemSetup::empty().with_setup(BootstrapSetup::new().with_protocol(ActorProtocol::Pekko));
  let pekko_system = ActorSystem::with_setup("PekkoCompat", Arc::new(ChannelBoundary::new()), pekko_setup);
  assert_eq!(pekko_system.guardian().path().root().address().protocol(), "pekko");
  assert_eq!(pekko_system.guardian().path().to_string(), "pekko://PekkoCompat/user");
}

#[test]
fn with_extensions_marks_actor_system_initialized() {
  let system =
    ActorSystem::with_extensions("InitWithExtensions", Arc::new(ChannelBoundary::new()), ExtensionStartup::new())
      .expect("actor system with empty extension startup must start");

  assert!(system.downgrade().is_initialized());
  system.downgrade().assert_initialized();
}

#[test]
fn new_and_try_with_setup_mark_actor_system_initialized() {
  let standard = ActorSystem::new("InitNew", Arc::new(ChannelBoundary::new()));
  assert!(standard.downgrade().is_initialized());
  standard.downgrade().assert_initialized();

  let configured =
    ActorSystem::try_with_setup("InitTryWithSetup", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty())
      .expect("actor system with empty setup must start");
  assert!(configured.downgrade().is_initialized());
  configured.downgrade().assert_initialized();
}
