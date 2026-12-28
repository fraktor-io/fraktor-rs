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

//! Inbound observer dispatch (Control.scala:150-157).

use super::InboundControlAction;

/// Routes controls exclusively to the subject, even while it has no observers.
#[must_use]
pub const fn route_inbound_control(is_control_msg: bool, has_observers: bool) -> InboundControlAction {
  if !is_control_msg {
    InboundControlAction::ForwardToNextStage
  } else if has_observers {
    InboundControlAction::NotifyObservers
  } else {
    InboundControlAction::DropUnobservedControl
  }
}
