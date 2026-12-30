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

//! The configuration of `NullEmptyStateTest.java:36-42` and `PrimitiveStateTest.java:36-42`.

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
};
use fraktor_persistence_testkit::memory::InMemoryJournal;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// Starts a system whose default journal keeps the serialized events in memory.
pub(crate) fn in_memory_test_kit(name: &str) -> ActorTestKit {
  let journal = PluginSettings::new(|_, _| Ok(AsyncWriteJournal::props(InMemoryJournal::new)));
  let persistence = PersistenceSetup::new().with_plugin("inmem", journal).with_default_journal("inmem");
  ActorTestKit::with_setup(name, ActorSystemSetup::empty().with_setup(persistence))
}
