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

//! The settings of the dispatcher.

/// The settings that decide about every message (`MessageDispatcher.scala:37, 50`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DispatchConfig {
  /// `untrusted-mode`.
  pub untrusted_mode: bool,
  /// `log-received-messages`.
  pub log_receive: bool,
  /// Whether debug logging was on when the dispatcher was made.
  pub debug_log_enabled: bool,
}
