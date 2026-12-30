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

//! Where a selector reports what happened to its sockets.

use super::IoEvent;

/// Where a selector reports what happened to its sockets.
///
/// A selector may call it from any thread and from within one of its own methods. It holds none of its
/// locks during the call, because the receiver may call the selector again.
pub trait IoEventSink: Send + Sync {
  /// Takes `event`. Never blocks.
  fn post(&self, event: IoEvent);
}
