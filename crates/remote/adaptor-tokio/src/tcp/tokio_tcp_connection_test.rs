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

use std::env;
use std::io::{ErrorKind, Read};
use std::net::{TcpListener, TcpStream as StdTcpStream};
use std::time::Duration;

use fraktor_remote_port::tls::{TlsError, TlsRecordProcessor, TlsSession};
use fraktor_remote_port::RemoteTransportPort;
use tokio::net::TcpStream;

use super::TokioTcpConnection;
use crate::TokioBindConfig;

/// A record processor whose `close_notify` record is `record`, so that a test decides whether it fits the socket.
struct ClosingProcessor {
  record: Vec<u8>,
  closed: bool,
}

impl TlsRecordProcessor for ClosingProcessor {
  fn receive(&mut self, _ciphertext: &[u8], _plaintext: &mut Vec<u8>) -> Result<(), TlsError> {
    Ok(())
  }

  fn send(&mut self, _plaintext: &[u8]) -> Result<(), TlsError> {
    Ok(())
  }

  fn take_ciphertext(&mut self, ciphertext: &mut Vec<u8>) -> Result<(), TlsError> {
    if self.closed {
      ciphertext.append(&mut self.record);
    }
    Ok(())
  }

  fn session(&self) -> Option<TlsSession> {
    None
  }

  fn close_outbound(&mut self) {
    self.closed = true;
  }

  fn is_inbound_done(&self) -> bool {
    false
  }
}

/// `duration` times `FRAKTOR_TEST_TIME_FACTOR`, so that a slow host gets more time.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite() && *factor > 0.0).unwrap_or(1.0))
}

/// A connection that announces its end with `record`, and the socket of its peer.
async fn connection_closing_with(record: Vec<u8>) -> (TokioTcpConnection, StdTcpStream) {
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
  let stream = TcpStream::connect(listener.local_addr().expect("address")).await.expect("connect");
  let (peer, _) = listener.accept().expect("accept");
  peer.set_read_timeout(Some(dilated(Duration::from_secs(5)))).expect("timeout");
  let processor = Box::new(ClosingProcessor { record, closed: false });
  let connection = TokioTcpConnection::from_tls(stream, &TokioBindConfig::new("127.0.0.1", 0), processor, Vec::new())
    .expect("connection");
  (connection, peer)
}

#[tokio::test]
async fn close_sends_the_complete_close_notify() {
  let record = vec![21, 3, 3, 0, 2, 1, 0];
  let (mut connection, mut peer) = connection_closing_with(record.clone()).await;

  connection.close();

  let mut received = Vec::new();
  peer.read_to_end(&mut received).expect("an ordinary end");
  assert_eq!(received, record);
}

#[tokio::test]
async fn close_resets_the_connection_when_the_peer_takes_only_a_part_of_close_notify() {
  // More than the buffers of both sockets hold, and the peer does not read before `close` has returned.
  let (mut connection, mut peer) = connection_closing_with(vec![21; 64 * 1024 * 1024]).await;

  connection.close();

  let mut received = Vec::new();
  // The kind tells the reset from a read that ran into its timeout.
  let end = peer.read_to_end(&mut received).map_err(|error| error.kind());
  assert_eq!(end, Err(ErrorKind::ConnectionReset), "after {} bytes of the record", received.len());
}
