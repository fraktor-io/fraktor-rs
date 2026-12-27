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

use alloc::{boxed::Box, vec::Vec};

use fraktor_remote_port::tcp::{ConnectionCloseCommand, ConnectionEvent, RemoteTcpConnectionPort};
use fraktor_stream_port::tcp::{TcpConnectionEvent, TcpConnectionPort};

use super::StreamConnection;

#[derive(Default)]
struct EchoConnection {
  written: Option<Vec<u8>>,
}

impl RemoteTcpConnectionPort for EchoConnection {
  fn write(&mut self, bytes: Vec<u8>) {
    self.written = Some(bytes);
  }

  fn resume_reading(&mut self) {}

  fn close(&mut self, _: ConnectionCloseCommand) {}

  fn poll_event(&mut self) -> Option<ConnectionEvent> {
    self.written.take().map(ConnectionEvent::Received)
  }
}

#[test]
fn write_hands_the_original_allocation_to_the_remote_connection() {
  let mut connection = StreamConnection::new(Box::<EchoConnection>::default());
  let buffer = b"payload".to_vec();
  let original = buffer.as_ptr();
  connection.write(buffer).expect("write accepted");
  let Some(TcpConnectionEvent::Received(received)) = connection.poll_event() else {
    panic!("expected the echoed write");
  };
  assert_eq!(received.as_ptr(), original);
  assert_eq!(received, b"payload");
}
