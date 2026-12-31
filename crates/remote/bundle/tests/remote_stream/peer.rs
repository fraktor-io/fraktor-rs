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

//! The other end of a connection: a plain socket, or `rustls` on one.

use std::{
  io::{ErrorKind, Read, Write},
  net::{Shutdown, TcpListener, TcpStream},
  sync::{Arc, Mutex, MutexGuard},
  thread::{self, JoinHandle},
  time::Duration,
};

use rustls::Connection;
use socket2::SockRef;

/// What the peer has seen of the end of this side.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Seen {
  Nothing,
  End,
  Reset,
}

struct View {
  tls: Option<Connection>,
  bytes: Vec<u8>,
  seen: Seen,
  /// Whether `close_notify` has come from this side.
  is_answered: bool,
  /// Why the peer refuses the connection.
  refusal: Option<rustls::Error>,
}

/// A peer that reads all the time, until the connection ends.
pub(crate) struct Peer {
  stream: TcpStream,
  view: Arc<Mutex<View>>,
  reader: Option<JoinHandle<()>>,
}

fn lock(view: &Mutex<View>) -> MutexGuard<'_, View> {
  view.lock().expect("peer")
}

impl View {
  fn take(&mut self, mut received: &[u8], mut stream: &TcpStream) {
    let Some(tls) = &mut self.tls else { return self.bytes.extend(received) };
    while !received.is_empty() && self.refusal.is_none() {
      if tls.read_tls(&mut received).expect("a slice") == 0 {
        break;
      }
      match tls.process_new_packets() {
        | Ok(state) => {
          let mut plaintext = vec![0; state.plaintext_bytes_to_read()];
          tls.reader().read_exact(&mut plaintext).expect("the decrypted bytes");
          self.bytes.extend(plaintext);
          self.is_answered |= state.peer_has_closed();
          if state.peer_has_closed() && self.seen == Seen::Nothing {
            self.seen = Seen::End;
          }
        },
        | Err(error) => self.refusal = Some(error),
      }
    }
    flush(tls, &mut stream);
  }
}

/// Sends what `tls` has to say. The connection may be gone already.
fn flush(tls: &mut Connection, stream: &mut impl Write) {
  while tls.wants_write() && tls.write_tls(stream).is_ok() {}
}

fn read_all(view: &Mutex<View>, mut stream: TcpStream) {
  let mut buffer = vec![0; 1 << 16];
  let last = loop {
    match stream.read(&mut buffer) {
      | Ok(0) => break Seen::End,
      | Ok(count) => lock(view).take(&buffer[..count], &stream),
      | Err(error) if error.kind() == ErrorKind::Interrupted => {},
      | Err(_) => break Seen::Reset,
    }
  };
  let mut view = lock(view);
  if view.seen == Seen::Nothing {
    view.seen = last;
  }
}

/// Drops `stream` with a reset. It is for a connection whose end is not what the test looks at, because an ordinary end
/// leaves the socket behind in the system for a while.
pub(crate) fn reset(stream: TcpStream) {
  // macOS refuses the option on a socket that the other side has reset, and that one leaves nothing behind.
  SockRef::from(&stream).set_linger(Some(Duration::ZERO)).unwrap_or_default();
}

/// Takes the connections that nobody has accepted at `listener` out of its queue, and drops them.
pub(crate) fn drain(listener: &TcpListener) {
  if listener.set_nonblocking(true).is_ok() {
    while listener.accept().is_ok() {}
  }
}

impl Peer {
  pub(crate) fn new(stream: TcpStream, tls: Option<Connection>) -> Self {
    let view =
      Arc::new(Mutex::new(View { tls, bytes: Vec::new(), seen: Seen::Nothing, is_answered: false, refusal: None }));
    // A client speaks first.
    if let Some(tls) = &mut lock(&view).tls {
      flush(tls, &mut &stream);
    }
    let (reading, socket) = (Arc::clone(&view), stream.try_clone().expect("a second handle"));
    let reader = thread::spawn(move || read_all(&reading, socket));
    Self { stream, view, reader: Some(reader) }
  }

  /// Sends `bytes`, in pieces of at most `piece` bytes on the wire.
  pub(crate) fn send_in_pieces(&self, bytes: &[u8], piece: usize) {
    let mut wire = Vec::new();
    match &mut lock(&self.view).tls {
      | Some(tls) => {
        tls.set_buffer_limit(None);
        tls.writer().write_all(bytes).expect("plaintext");
        flush(tls, &mut wire);
      },
      | None => wire.extend(bytes),
    }
    for piece in wire.chunks(piece) {
      (&self.stream).write_all(piece).expect("the connection takes the bytes");
    }
  }

  pub(crate) fn send(&self, bytes: &[u8]) {
    self.send_in_pieces(bytes, usize::MAX);
  }

  /// Sends `close_notify` when there is TLS, and leaves the transport open.
  pub(crate) fn close_notify(&self) {
    if let Some(tls) = &mut lock(&self.view).tls {
      tls.send_close_notify();
      flush(tls, &mut &self.stream);
    }
  }

  /// Ends the output, with `close_notify` when there is TLS.
  pub(crate) fn finish(&self) {
    self.close_notify();
    self.stream.shutdown(Shutdown::Write).expect("shutdown");
  }

  /// Resets the connection.
  pub(crate) fn reset(mut self) {
    SockRef::from(&self.stream).set_linger(Some(Duration::ZERO)).expect("linger");
    self.stop_reading();
  }

  /// Ends the reader, whose handle keeps the socket open.
  fn stop_reading(&mut self) {
    // The socket may be gone already.
    self.stream.shutdown(Shutdown::Read).unwrap_or_default();
    if let Some(reader) = self.reader.take() {
      reader.join().expect("the reader");
    }
  }

  pub(crate) fn bytes(&self) -> Vec<u8> {
    lock(&self.view).bytes.clone()
  }

  pub(crate) fn len(&self) -> usize {
    lock(&self.view).bytes.len()
  }

  pub(crate) fn seen(&self) -> Seen {
    lock(&self.view).seen
  }

  pub(crate) fn is_answered(&self) -> bool {
    lock(&self.view).is_answered
  }

  pub(crate) fn refusal(&self) -> Option<rustls::Error> {
    lock(&self.view).refusal.clone()
  }
}

impl Drop for Peer {
  /// Ends the connection in order. The system still delivers what the peer has sent before.
  fn drop(&mut self) {
    if self.reader.is_some() {
      self.stop_reading();
    }
  }
}
