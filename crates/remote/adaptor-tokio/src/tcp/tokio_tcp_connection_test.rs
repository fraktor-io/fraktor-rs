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
use std::net::{Shutdown, TcpListener, TcpStream as StdTcpStream};
use std::time::Duration;

use fraktor_remote_port::tls::{TlsError, TlsRecordProcessor, TlsSession};
use fraktor_remote_port::{FrameDecodeError, FrameDecoderPort, FrameSinkPort, RemoteTransportPort};
use tokio::net::TcpStream;

use super::TokioTcpConnection;
use crate::{TokioBindConfig, TokioTransportError};

/// A record processor whose `close_notify` record is `record`, so that a test decides whether it fits the socket.
#[derive(Default)]
struct ClosingProcessor {
  record: Vec<u8>,
  closed: bool,
  /// Whether the record cannot be encrypted.
  fails: bool,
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
      if self.fails {
        return Err(TlsError::Failed("no close_notify".to_owned()));
      }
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

/// Takes every input as one frame.
struct WholeInput;

impl FrameDecoderPort for WholeInput {
  fn offer_and_drain(&mut self, chunk: &[u8], sink: &mut dyn FrameSinkPort) -> Result<usize, FrameDecodeError> {
    sink.on_frame(1, chunk);
    Ok(1)
  }

  fn end_of_input(&mut self) -> Result<(), FrameDecodeError> {
    Ok(())
  }

  fn cancel(&mut self) {}
}

/// The frames that a read delivered.
#[derive(Default)]
struct Frames(Vec<Vec<u8>>);

impl FrameSinkPort for Frames {
  fn on_frame(&mut self, _stream_id: u8, frame: &[u8]) {
    self.0.push(frame.to_vec());
  }
}

/// A connection that announces its end with `record`, and the socket of its peer.
async fn connection_closing_with(record: Vec<u8>) -> (TokioTcpConnection, StdTcpStream) {
  connection_with(ClosingProcessor { record, ..ClosingProcessor::default() }, Vec::new()).await
}

/// A connection that got `early` along with the end of the handshake, and the socket of its peer.
async fn connection_with(processor: ClosingProcessor, early: Vec<u8>) -> (TokioTcpConnection, StdTcpStream) {
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
  let stream = TcpStream::connect(listener.local_addr().expect("address")).await.expect("connect");
  let (peer, _) = listener.accept().expect("accept");
  peer.set_read_timeout(Some(dilated(Duration::from_secs(5)))).expect("timeout");
  let connection =
    TokioTcpConnection::from_tls(stream, &TokioBindConfig::new("127.0.0.1", 0), Box::new(processor), early)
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

#[tokio::test]
async fn shutdown_write_closes_the_connection_when_the_record_processor_fails() {
  let processor = ClosingProcessor { fails: true, ..ClosingProcessor::default() };
  let (mut connection, mut peer) = connection_with(processor, Vec::new()).await;

  let failure = TokioTransportError::Tls(TlsError::Failed("no close_notify".to_owned()));
  assert_eq!(connection.shutdown_write().await, Err(failure));

  assert_eq!(peer.read(&mut [0]).map_err(|error| error.kind()), Ok(0), "the peer sees the end");
  assert_eq!(connection.shutdown_write().await, Err(TokioTransportError::Closed));
}

#[tokio::test]
async fn a_closed_connection_delivers_no_early_plaintext() {
  let (mut connection, _peer) = connection_with(ClosingProcessor::default(), b"early".to_vec()).await;
  connection.close();

  let mut frames = Frames::default();
  let read = connection.read_frames_into(&mut WholeInput, &mut frames).await;

  assert_eq!((read, frames.0), (Err(TokioTransportError::Closed), Vec::new()));
}

/// A cancelled read leaves the reply of the record processor in `outbound`.
#[tokio::test]
async fn a_read_sends_the_pending_reply_before_it_waits_for_the_peer() {
  let (mut connection, mut peer) = connection_with(ClosingProcessor::default(), b"early".to_vec()).await;
  connection.outbound.extend_from_slice(b"reply");
  peer.shutdown(Shutdown::Write).expect("shutdown");

  let mut frames = Frames::default();
  let read = connection.read_frames_into(&mut WholeInput, &mut frames).await;

  assert_eq!((read, frames.0), (Ok(1), vec![b"early".to_vec()]));
  let mut received = Vec::new();
  peer.read_to_end(&mut received).expect("an ordinary end");
  assert_eq!(received, b"reply");
}
