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

//! Where the async inputs of one interpreter go (`onAsyncInput`, `ActorGraphInterpreter.scala:695-703`).

use alloc::collections::VecDeque;

use super::AsyncInput;
use crate::kernel::sync::Arc;

/// Hands one input to the actor that hosts the interpreter, as a message of its own.
pub(crate) type AsyncInputHost = Arc<dyn Fn(AsyncInput) + Send + Sync>;

pub(crate) enum AsyncInputRoute {
  /// No actor hosts the interpreter: its owner takes the inputs in arrival order.
  Standalone(VecDeque<AsyncInput>),
  /// The mailbox of the hosting actor holds the inputs.
  Hosted(AsyncInputHost),
}
