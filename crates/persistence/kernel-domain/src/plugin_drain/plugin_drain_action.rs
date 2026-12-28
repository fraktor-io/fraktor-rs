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

//! Result of a shutdown or completion notification.

/// Effect for the plugin termination hook.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PluginDrainAction {
  /// No notification is due.
  Continue,
  /// All calls have returned. Notify the waiter once.
  ReplyDone,
}
