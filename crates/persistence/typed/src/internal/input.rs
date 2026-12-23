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

//! What the aggregate handles now or after the store has answered.

use alloc::boxed::Box;
use core::any::Any;

use fraktor_actor_typed::behavior::Signal;

/// One input of the aggregate, in the order of arrival.
pub(crate) enum Input<M> {
  /// A command of the aggregate's own protocol.
  Command(M),
  /// A message of another type, for an interceptor inside the aggregate's behavior.
  Erased(Box<dyn Any + Send>),
  /// A signal, which waits like a command but never overflows the stash.
  Signal(Signal),
}
