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

//! Routing action produced by [`super::OutboundControlJunction`].

use super::JunctionMessage;

/// Action emitted when an ordinary or control message enters [`super::OutboundControlJunction`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutboundControlAction<M> {
  /// Emit the message immediately downstream because the buffer was empty and demand was positive.
  Emit(JunctionMessage<M>),
  /// Enqueue the message in the FIFO buffer until downstream requests it.
  Buffered,
  /// Drop a control message because the buffer reached its cap, or any message after stop.
  Dropped(JunctionMessage<M>),
}
