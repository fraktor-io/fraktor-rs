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

//! A test actor on an alias of the calling-thread dispatcher starts once its
//! handle is attached, as one that names the dispatcher directly does
//! (`CallingThreadDispatcher.register` runs the queue after `super.register`,
//! `CallingThreadDispatcher.scala:183-191`, #259).

use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const ALIAS: &str = "calling-thread-alias";

struct Quiet;

impl Actor for Quiet {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn a_test_actor_on_an_alias_of_the_calling_thread_dispatcher_starts_with_its_handle() {
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher(ALIAS, CALLING_THREAD_DISPATCHER_ID);
  let dispatchers = Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_string(),
    kind: DispatcherKind::CallingThread,
  }]);
  let mut spec = FraktorSpec::with_setup(
    "CallingThreadAliasSpawnTest",
    ActorSystemSetup::empty().with_setup(settings).with_setup(dispatchers),
  );
  let handle = ActorHandle::new();

  spec
    .system()
    .downgrade()
    .try_spawn_test_actor(None, Props::new(|| Quiet).with_dispatcher(ALIAS), None, handle.clone())
    .expect("the test actor spawns");

  assert!(handle.has_started(), "the actor started before its handle was attached");
  spec.terminate();
}
