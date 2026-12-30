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

//! The log of what finds the plugins of an actor system.

use alloc::format;

use fraktor_actor_kernel::kernel::actor::{
  actor_system::WeakActorSystem,
  logging::{LogClass, LogPublisher},
};

/// Returns the log of `class_name` in `system`, if the system has an event stream.
pub(super) fn publisher(system: &WeakActorSystem, class_name: &str) -> Option<LogPublisher> {
  let dead_letters = system.dead_letters();
  let address = dead_letters.path().root().address().clone();
  let source = format!("{class_name}({}://{})", address.protocol(), address.system());
  system.event_stream().map(|stream| LogPublisher::new(&stream, &source, LogClass::new(0)))
}
