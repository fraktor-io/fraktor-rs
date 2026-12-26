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

//! One run of an outbound stream (`OutboundStreamMatValues`, `Association.scala:130-133`).

use fraktor_stream_kernel::kernel::{flow_control::SharedKillSwitch, operators::sink::SinkCompletion};

use crate::kernel::artery::outbound::OutboundStopError;

/// What a materialization of an outbound stream leaves behind.
pub(crate) struct OutboundRun {
  /// `None` once it was used.
  pub(crate) kill_switch: Option<SharedKillSwitch>,
  pub(crate) completed: SinkCompletion,
  /// Why the association stopped the run.
  pub(crate) stopping: Option<OutboundStopError>,
}
