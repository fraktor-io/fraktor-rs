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

//! Shutdown hints (ArteryTransport.scala:918-937).

use super::TerminationHintAction;

/// Selects the effects of a termination hint before the origin check.
#[must_use]
pub const fn on_termination_hint(in_control_stream: bool, has_sender: bool) -> TerminationHintAction {
  if !has_sender {
    TerminationHintAction::LogMissingSender
  } else if in_control_stream {
    TerminationHintAction::ReplyAndScheduleHarmlessQuarantine
  } else {
    TerminationHintAction::ReplyOnly
  }
}
