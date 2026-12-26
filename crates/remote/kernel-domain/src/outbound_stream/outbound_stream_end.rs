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

//! How an outbound stream ended (`Association.scala:965-1082`).

use super::OutboundRestart;

/// How an outbound stream ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboundStreamEnd {
  /// It completed.
  Completed,
  /// The transport pulled its kill switch (`ShutdownSignal`).
  TransportShutdown,
  /// The materializer stopped (`AbruptTerminationException`).
  Terminated,
  /// It was idle (`OutboundStreamStopIdleSignal`).
  StoppedIdle,
  /// The peer is quarantined (`OutboundStreamStopQuarantinedSignal`).
  StoppedQuarantined,
  /// It failed for another reason.
  Failed,
}

impl OutboundStreamEnd {
  /// How the stream starts again. `is_closed` says that the transport has shut down or that the association
  /// was removed after quarantine (`Association.scala:991-1000`, `1002-1080`).
  #[must_use]
  pub const fn restart(self, is_closed: bool) -> OutboundRestart {
    if is_closed {
      return OutboundRestart::Never;
    }
    match self {
      | Self::TransportShutdown | Self::Terminated => OutboundRestart::Never,
      | Self::Completed | Self::StoppedIdle | Self::StoppedQuarantined => OutboundRestart::Lazy,
      | Self::Failed => OutboundRestart::Counted,
    }
  }

  /// Whether the end quarantines the peer, because system messages may be lost with the control stream
  /// (`Association.scala:1040-1048`).
  #[must_use]
  pub const fn quarantines(self, is_control: bool, is_closed: bool) -> bool {
    match self {
      | Self::StoppedIdle | Self::Failed => is_control && !is_closed,
      | Self::Completed | Self::TransportShutdown | Self::Terminated | Self::StoppedQuarantined => false,
    }
  }
}
