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

//! What the daemon knows about a deployment before it creates the actor.

/// The properties of a `DaemonMsgCreate` that decide about it (`RemoteDaemon.scala:173-193, 244-245`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CreateRequest {
  /// `untrusted-mode` is on.
  pub is_untrusted: bool,
  /// The allow list is disabled or has the class.
  pub is_class_allowed: bool,
  /// The path has an element, and the first one is `remote`.
  pub is_remote_path: bool,
}
