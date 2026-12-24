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

//! Unit tests for the test actor that a test kit starts.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;

use super::spawn_test_actor;
use crate::test_kit::TestActorQueue;

mod test_actor_watch_mbt_test;

#[test]
fn a_stopped_test_actor_is_released_once_its_reference_is_dropped() {
  let mut system = ActorSystem::new("TestKitBaseTest", Arc::new(ChannelBoundary::new()));
  let queue = Arc::new(TestActorQueue::new());
  let released = Arc::downgrade(&queue);
  let reference = spawn_test_actor(&system.downgrade(), "released", queue, false);

  system.downgrade().stop(&reference);
  system.run_until_idle();
  drop(reference);

  assert!(released.upgrade().is_none(), "the stopped test actor keeps its queue alive");
}
