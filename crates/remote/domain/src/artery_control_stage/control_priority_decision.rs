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

//! Outbound arbitration (Control.scala:220-242).

use super::OutboundControlPick;

/// Selects the next producer without reordering the existing queue.
#[must_use]
pub const fn next_outbound_slot(has_queued_control: bool, has_upstream_sysmsg: bool) -> OutboundControlPick {
  if has_queued_control {
    OutboundControlPick::EmitControl
  } else if has_upstream_sysmsg {
    OutboundControlPick::EmitSysMsg
  } else {
    OutboundControlPick::Wait
  }
}
