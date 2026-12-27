// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The log of the parts that belong to an actor system.

use alloc::format;

use fraktor_actor_kernel::kernel::actor::{
  actor_system::WeakActorSystem,
  logging::{LogClass, LogPublisher},
};

/// Returns the publisher of `class_name` in `system`, as `Logging(system, classOf[...])` does, or
/// `None` when the system is gone.
pub(super) fn publisher(system: &WeakActorSystem, class_name: &str) -> Option<LogPublisher> {
  let stream = system.event_stream()?;
  let dead_letters = system.dead_letters();
  let address = dead_letters.path().root().address().clone();
  let source = format!("{class_name}({}://{})", address.protocol(), address.system());
  Some(LogPublisher::new(&stream, &source, LogClass::new(0)))
}
