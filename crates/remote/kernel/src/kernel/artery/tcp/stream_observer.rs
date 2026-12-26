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

//! Tells the TCP stage what an adaptor reports (`TcpStages.scala:309-334`).

use alloc::{boxed::Box, string::String};

use fraktor_remote_port::tcp::{RemoteTcpConnectionPort, RemoteTcpObserver};
use fraktor_stream_kernel::kernel::io::tcp::TcpConnectionHandle;
use fraktor_stream_port::{IoErrorKind, PortIoError};

use super::StreamConnection;

/// The stage of one materialization. What comes after its end is dropped, and with it the connection.
pub(super) struct StreamObserver {
  stage: TcpConnectionHandle,
}

impl StreamObserver {
  pub(super) const fn new(stage: TcpConnectionHandle) -> Self {
    Self { stage }
  }
}

impl RemoteTcpObserver for StreamObserver {
  fn connected(&self, connection: Box<dyn RemoteTcpConnectionPort>) {
    self.stage.connect(Box::new(StreamConnection::new(connection)));
  }

  fn connect_failed(&self, reason: String) {
    self.stage.fail_connect(PortIoError::new(IoErrorKind::Other, reason));
  }

  fn events_ready(&self) {
    self.stage.poll_events();
  }
}
