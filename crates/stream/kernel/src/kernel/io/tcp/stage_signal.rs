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

//! Internal async signals from delay probes and [`TcpConnectionHandle`](super::TcpConnectionHandle) to
//! [`TcpConnectionStage`](super::TcpConnectionStage).

use alloc::boxed::Box;

use fraktor_stream_port::tcp::{TcpCloseCommand, TcpConnectionPort};
use fraktor_stream_port::PortIoError;

pub(super) enum TcpStageSignal {
  Connected(Option<Box<dyn TcpConnectionPort>>),
  ConnectFailed(PortIoError),
  PollEvents,
  WriteDelayAck,
  ConnectionLost(PortIoError),
}

impl Drop for TcpStageSignal {
  fn drop(&mut self) {
    if let Self::Connected(Some(port)) = self {
      port.close(TcpCloseCommand::Abort);
    }
  }
}
