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
use std::io::{ErrorKind, Read, Write};
use std::mem;
use std::net::{Shutdown, TcpListener, TcpStream as StdTcpStream};
use std::sync::Arc;
use std::time::Duration;

use fraktor_remote_port::tls::{RemoteTlsEnginePort, TlsError, TlsRecordProcessor, TlsSession};
use fraktor_remote_port::{FrameDecodeError, FrameDecoderPort, FrameSinkPort, RemoteTransportPort};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::time::timeout;

use super::{TokioTcpConnection, TokioTlsHandshake};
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
async fn connection_with(
  processor: impl TlsRecordProcessor + 'static,
  early: Vec<u8>,
) -> (TokioTcpConnection, StdTcpStream) {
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

/// A record processor that refuses every input, with an alert that the sockets cannot hold.
struct RefusingProcessor {
  refused: bool,
  /// Tells the test that the read has taken the alert.
  alert_taken: Arc<Notify>,
}

impl TlsRecordProcessor for RefusingProcessor {
  fn receive(&mut self, _ciphertext: &[u8], plaintext: &mut Vec<u8>) -> Result<(), TlsError> {
    plaintext.extend_from_slice(b"before the bad record");
    self.refused = true;
    Err(bad_record())
  }

  fn send(&mut self, _plaintext: &[u8]) -> Result<(), TlsError> {
    Ok(())
  }

  fn take_ciphertext(&mut self, ciphertext: &mut Vec<u8>) -> Result<(), TlsError> {
    if mem::take(&mut self.refused) {
      ciphertext.extend_from_slice(&vec![21; 64 * 1024 * 1024]);
      self.alert_taken.notify_one();
    }
    Ok(())
  }

  fn session(&self) -> Option<TlsSession> {
    None
  }

  fn close_outbound(&mut self) {}

  fn is_inbound_done(&self) -> bool {
    false
  }
}

fn bad_record() -> TlsError {
  TlsError::Failed("bad record".to_owned())
}

/// A connection whose read was cancelled while the alert for a bad record waited for the peer.
async fn connection_cancelled_during_the_alert() -> (TokioTcpConnection, StdTcpStream) {
  let alert_taken = Arc::new(Notify::new());
  let processor = RefusingProcessor { refused: false, alert_taken: Arc::clone(&alert_taken) };
  let (mut connection, mut peer) = connection_with(processor, Vec::new()).await;
  peer.write_all(&[0]).expect("write");
  let (mut decoder, mut frames) = (WholeInput, Frames::default());
  tokio::select! {
    biased;
    read = connection.read_frames_into(&mut decoder, &mut frames) => panic!("the alert did not wait: {read:?}"),
    () = alert_taken.notified() => {},
  }
  assert!(frames.0.is_empty());
  (connection, peer)
}

/// `TLSActor.scala:364-371`: the user side fails before the alert is flushed.
#[tokio::test]
async fn a_read_reports_the_tls_failure_after_a_read_was_cancelled_during_the_alert() {
  let (mut connection, _peer) = connection_cancelled_during_the_alert().await;

  for expected in [TokioTransportError::Tls(bad_record()), TokioTransportError::Closed] {
    let mut frames = Frames::default();
    let read =
      timeout(dilated(Duration::from_secs(5)), connection.read_frames_into(&mut WholeInput, &mut frames)).await;
    let read = read.expect("the read does not wait");
    assert_eq!((read, frames.0), (Err(expected), Vec::new()));
  }
}

#[tokio::test]
async fn a_read_that_is_cancelled_during_the_alert_closes_the_socket() {
  let (_connection, mut peer) = connection_cancelled_during_the_alert().await;

  let mut received = Vec::new();
  let end = peer.read_to_end(&mut received).map_err(|error| error.kind());
  assert!(matches!(end, Ok(_) | Err(ErrorKind::ConnectionReset)), "{end:?} after {} bytes", received.len());
}

#[tokio::test]
async fn the_write_side_reports_the_tls_failure_after_a_read_was_cancelled_during_the_alert() {
  let failure = Err(TokioTransportError::Tls(bad_record()));

  let (mut connection, _peer) = connection_cancelled_during_the_alert().await;
  connection.write(b"late");
  let flushed = timeout(dilated(Duration::from_secs(5)), connection.flush_outbound()).await;
  assert_eq!(flushed.expect("the flush does not wait"), failure);

  let (mut connection, _peer) = connection_cancelled_during_the_alert().await;
  let shut_down = timeout(dilated(Duration::from_secs(5)), connection.shutdown_write()).await;
  assert_eq!(shut_down.expect("the shutdown does not wait"), failure);
}

/// Creates a [`ClosingProcessor`] for every connection, and accepts every peer.
struct ClosingEngines;

impl RemoteTlsEnginePort for ClosingEngines {
  fn create_server_processor(&self, _hostname: &str, _port: u16) -> Result<Box<dyn TlsRecordProcessor>, TlsError> {
    Ok(Box::new(ClosingProcessor::default()))
  }

  fn create_client_processor(&self, hostname: &str, port: u16) -> Result<Box<dyn TlsRecordProcessor>, TlsError> {
    self.create_server_processor(hostname, port)
  }

  fn verify_client_session(&self, _hostname: &str, _session: &TlsSession) -> Result<(), TlsError> {
    Ok(())
  }

  fn verify_server_session(&self, _hostname: &str, _session: &TlsSession) -> Result<(), TlsError> {
    Ok(())
  }
}

/// The future of every caller holds these, so neither may keep its read buffer of 4096 bytes inline (#4253).
/// `clippy::large_futures` sees them only where this workspace awaits them.
#[tokio::test]
async fn the_futures_of_a_connection_stay_small() {
  let (mut connection, _peer) = connection_closing_with(Vec::new()).await;
  let reading = size_of_val(&connection.read_frames_into(&mut WholeInput, &mut Frames::default()));
  let engines: Arc<dyn RemoteTlsEnginePort> = Arc::new(ClosingEngines);
  let stream = connection.stream.take().expect("an open connection");
  let handshake = TokioTlsHandshake::client(stream, "localhost", 0, &connection.config, &engines).expect("processor");
  let completing = size_of_val(&handshake.complete());

  for (name, size) in [("read_frames_into", reading), ("complete", completing)] {
    assert!(size < 4096, "{name} takes {size} bytes: {:?}", (reading, completing));
  }
}
