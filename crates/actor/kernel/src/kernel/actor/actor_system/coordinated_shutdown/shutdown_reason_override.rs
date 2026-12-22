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

//! The reason-specific overrides of a coordinated shutdown.

/// The values `pekko.coordinated-shutdown.reason-overrides` replaces for one
/// reason.
///
/// Mirrors an entry of `reason-overrides` in `reference.conf`
/// (`actor/src/main/resources/reference.conf:1334-1347`), which
/// `confWithOverrides` merges over the general values
/// (`CoordinatedShutdown.scala:205-212`). A value left as `None` keeps the
/// general one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShutdownReasonOverride {
  /// Replaces `terminate-actor-system`.
  pub terminate_actor_system: Option<bool>,
  /// Replaces `exit-jvm`: whether the process exits after the shutdown.
  pub exit_process: Option<bool>,
  /// Replaces `exit-code`.
  pub exit_code: Option<i32>,
}
