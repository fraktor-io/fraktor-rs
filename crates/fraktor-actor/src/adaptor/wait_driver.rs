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

//! Lets a thread's blocking waits drive an actor system.

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;

/// Lets the blocking waits of the current thread drive `system`.
///
/// A ported test asks an actor and waits for the reply on the test thread. The
/// port drives a system from one thread, so the wait has to run the system;
/// after this call, the thread's waits on `system` do so. It is
/// [`ActorSystem::attach_wait_driver`], kept at this path for its callers.
pub fn attach_wait_driver(system: &ActorSystem) {
  system.attach_wait_driver();
}
