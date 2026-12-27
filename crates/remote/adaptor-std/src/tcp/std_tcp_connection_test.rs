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
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_remote_port::tls::{TlsError, TlsRecordProcessor, TlsSession};
use fraktor_remote_port::{FrameDecodeError, FrameDecoderPort, FrameSinkPort, RemoteTransportPort};

use super::StdTcpConnection;
use crate::tcp::{TcpBindConfig, TcpTransportError};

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
fn connection_closing_with(record: Vec<u8>) -> (StdTcpConnection, TcpStream) {
  connection_with(record, Vec::new())
}

/// A connection that got `early` along with the end of the handshake, and the socket of its peer.
fn connection_with(record: Vec<u8>, early: Vec<u8>) -> (StdTcpConnection, TcpStream) {
  connection_through(Box::new(ClosingProcessor { record, closed: false }), early)
}

fn connection_through(processor: Box<dyn TlsRecordProcessor>, early: Vec<u8>) -> (StdTcpConnection, TcpStream) {
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
  let stream = TcpStream::connect(listener.local_addr().expect("address")).expect("connect");
  let (peer, _) = listener.accept().expect("accept");
  peer.set_read_timeout(Some(dilated(Duration::from_secs(5)))).expect("timeout");
  let connection =
    StdTcpConnection::from_tls(stream, &TcpBindConfig::new("127.0.0.1", 0), processor, early).expect("connection");
  (connection, peer)
}

#[test]
fn close_sends_the_complete_close_notify() {
  let record = vec![21, 3, 3, 0, 2, 1, 0];
  let (mut connection, mut peer) = connection_closing_with(record.clone());

  connection.close();

  let mut received = Vec::new();
  peer.read_to_end(&mut received).expect("an ordinary end");
  assert_eq!(received, record);
}

#[test]
fn close_resets_the_connection_when_the_peer_takes_only_a_part_of_close_notify() {
  // More than the buffers of both sockets hold, and the peer does not read before `close` has returned.
  let (mut connection, mut peer) = connection_closing_with(vec![21; 64 * 1024 * 1024]);

  connection.close();

  let mut received = Vec::new();
  // The kind tells the reset from a read that ran into its timeout.
  let end = peer.read_to_end(&mut received).map_err(|error| error.kind());
  assert_eq!(end, Err(ErrorKind::ConnectionReset), "after {} bytes of the record", received.len());
}

#[test]
fn a_closed_connection_delivers_no_early_plaintext() {
  let (mut connection, _peer) = connection_with(Vec::new(), b"early".to_vec());
  connection.close();

  let mut frames = Frames::default();
  let read = connection.read_frames_into(&mut WholeInput, &mut frames);

  assert_eq!((read, frames.0), (Err(TcpTransportError::Closed), Vec::new()));
}

/// Takes the plaintext as its ciphertext, notes the length and the capacity of the buffers that it gets, and
/// fails after it has written `BROKEN`.
struct NotingProcessor {
  pending: Vec<u8>,
  buffers: Arc<Mutex<Vec<(usize, usize)>>>,
}

const BROKEN: &[u8] = b"broken";

impl TlsRecordProcessor for NotingProcessor {
  fn receive(&mut self, _ciphertext: &[u8], _plaintext: &mut Vec<u8>) -> Result<(), TlsError> {
    Ok(())
  }

  fn send(&mut self, plaintext: &[u8]) -> Result<(), TlsError> {
    self.pending.extend_from_slice(plaintext);
    Ok(())
  }

  fn take_ciphertext(&mut self, ciphertext: &mut Vec<u8>) -> Result<(), TlsError> {
    self.buffers.lock().expect("buffers").push((ciphertext.len(), ciphertext.capacity()));
    ciphertext.extend_from_slice(&self.pending);
    let broken = self.pending == BROKEN;
    self.pending.clear();
    if broken {
      return Err(TlsError::Failed("broken".to_owned()));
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

#[test]
fn tls_writes_share_one_buffer_that_is_empty_before_each() {
  let buffers = Arc::new(Mutex::new(Vec::new()));
  let processor = NotingProcessor { pending: Vec::new(), buffers: Arc::clone(&buffers) };
  let (mut connection, mut peer) = connection_through(Box::new(processor), Vec::new());

  connection.write(b"the first record");
  connection.write(b"second");
  connection.write(b"third");

  let buffers = buffers.lock().expect("buffers").clone();
  assert_eq!(buffers.iter().map(|(length, _)| *length).collect::<Vec<_>>(), [0, 0, 0]);
  assert_eq!(buffers[0].1, 0);
  assert!(buffers[1].1 >= b"the first record".len(), "{buffers:?}");
  assert_eq!(buffers[2].1, buffers[1].1, "the later writes request no memory");
  connection.close();
  let mut received = Vec::new();
  peer.read_to_end(&mut received).expect("an ordinary end");
  assert_eq!(received, b"the first recordsecondthird");
}

#[test]
fn a_failed_tls_write_sends_nothing_and_releases_the_buffer() {
  let processor = NotingProcessor { pending: Vec::new(), buffers: Arc::default() };
  let (mut connection, mut peer) = connection_through(Box::new(processor), Vec::new());

  connection.write(b"sent");
  connection.write(BROKEN);

  assert_eq!(connection.ciphertext.capacity(), 0);
  let mut received = Vec::new();
  peer.read_to_end(&mut received).expect("an ordinary end");
  assert_eq!(received, b"sent");
}
