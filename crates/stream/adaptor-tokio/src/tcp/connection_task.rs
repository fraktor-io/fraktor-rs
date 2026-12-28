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

//! The task that owns the socket of a connection (`TcpConnection.scala`).

use std::{
  future::poll_fn,
  io::{ErrorKind, Result as IoResult},
  task::Poll,
};

use fraktor_stream_port::{
  tcp::{TcpCloseCommand, TcpConnectionEvent},
  PortIoError,
};
use tokio::{io::AsyncWriteExt, sync::mpsc::UnboundedReceiver};

use super::{Command, EventReporter, OpenSocket};
use crate::io_error_conversion::to_port_error;

/// The size of one read (`pekko.io.tcp.direct-buffer-size`).
const READ_SIZE: usize = 128 * 1024;

enum Wake {
  Command(Command),
  /// The stream has dropped its end.
  StreamLeft,
  Writable,
  Readable,
}

pub(super) struct ConnectionTask {
  /// Closed before the reporter tells of an end, also when the runtime drops the task.
  socket: OpenSocket,
  reporter: EventReporter,
  /// `None` once the stream is gone.
  commands: Option<UnboundedReceiver<Command>>,
  /// The write in flight, and how much of it is written.
  outbound: Option<(Vec<u8>, usize)>,
  /// The close that waits for the write in flight.
  closing: Option<TcpCloseCommand>,
  is_reading: bool,
  has_output_ended: bool,
  has_peer_ended: bool,
  /// A close has found a write in flight, so the connection no longer ends with its stream
  /// (`unsignDeathPact`, `TcpConnection.scala:326-330`).
  outlives_stream: bool,
}

impl ConnectionTask {
  pub(super) const fn new(socket: OpenSocket, commands: UnboundedReceiver<Command>, reporter: EventReporter) -> Self {
    Self {
      socket,
      reporter,
      commands: Some(commands),
      outbound: None,
      closing: None,
      is_reading: false,
      has_output_ended: false,
      has_peer_ended: false,
      outlives_stream: false,
    }
  }

  /// Serves the connection until it ends.
  ///
  /// A connection that outlives its stream ends as in Pekko, where nobody but the peer can end it:
  /// it needs a read that the stream has asked for, or a write in flight, to notice the peer.
  pub(super) async fn serve(mut self) {
    let mut buffer = vec![0_u8; READ_SIZE];
    // Tokio writes only after it has seen the socket ready once. A failed socket is ready, too, and
    // tells its error at the next read or write.
    drop(self.socket.stream.writable().await);
    let last = loop {
      let last = match self.next().await {
        | Wake::Command(command) => self.accept(command),
        | Wake::StreamLeft if !self.outlives_stream => break None,
        | Wake::StreamLeft => {
          self.commands = None;
          None
        },
        | Wake::Writable => self.write(),
        | Wake::Readable => self.read(&mut buffer),
      };
      let last = match last {
        | None => self.close_when_written().await,
        | last => last,
      };
      if last.is_some() {
        break last;
      }
    };
    // An abort resets the peer, and so does a stream that leaves (`TcpConnection.scala:404-419`).
    if last.as_ref().is_some_and(|last| *last != TcpConnectionEvent::Aborted) {
      self.socket.finish();
    }
    let Self { socket, reporter, .. } = self;
    drop(socket);
    if let Some(last) = last {
      reporter.end(last);
    }
  }

  async fn next(&mut self) -> Wake {
    poll_fn(|cx| {
      if let Some(Poll::Ready(command)) = self.commands.as_mut().map(|commands| commands.poll_recv(cx)) {
        return Poll::Ready(command.map_or(Wake::StreamLeft, Wake::Command));
      }
      if self.outbound.is_some() && self.socket.stream.poll_write_ready(cx).is_ready() {
        return Poll::Ready(Wake::Writable);
      }
      if self.is_reading && self.socket.stream.poll_read_ready(cx).is_ready() {
        return Poll::Ready(Wake::Readable);
      }
      Poll::Pending
    })
    .await
  }

  fn accept(&mut self, command: Command) -> Option<TcpConnectionEvent> {
    match command {
      // A closing connection takes no more writes (`TcpConnection.scala:126-157`).
      | Command::Write(_) if self.closing.is_some() || self.has_output_ended => {},
      // `TcpConnection.scala:447-449`
      | Command::Write(bytes) if bytes.is_empty() => self.reporter.report(TcpConnectionEvent::WriteAck),
      // What the system takes at once is not in flight for a close (`TcpConnection.scala:179-182`).
      | Command::Write(bytes) => {
        self.outbound = Some((bytes, 0));
        return self.write();
      },
      | Command::ResumeReading => self.is_reading = !self.has_peer_ended,
      | Command::Close(TcpCloseCommand::Abort) => return Some(TcpConnectionEvent::Aborted),
      // Only `Close` and `Abort` count once the output has ended (`TcpConnection.scala:151-157`).
      | Command::Close(TcpCloseCommand::ConfirmedClose) if self.has_output_ended => {},
      // The first close that waits for a write stays (`TcpConnection.scala:126-148`).
      | Command::Close(command) => {
        self.closing.get_or_insert(command);
        self.outlives_stream |= self.outbound.is_some();
      },
    }
    None
  }

  fn write(&mut self) -> Option<TcpConnectionEvent> {
    let (bytes, written) = self.outbound.as_mut()?;
    match retry(self.socket.stream.try_write(&bytes[*written..])) {
      | Ok(count) => *written += count.unwrap_or_default(),
      | Err(error) => return Some(TcpConnectionEvent::ErrorClosed(error)),
    }
    if *written == bytes.len() {
      self.outbound = None;
      self.reporter.report(TcpConnectionEvent::WriteAck);
    }
    None
  }

  /// Reads once for each `ResumeReading` (`TcpConnection.scala:253-307`).
  fn read(&mut self, buffer: &mut [u8]) -> Option<TcpConnectionEvent> {
    let count = match retry(self.socket.stream.try_read(buffer)) {
      | Ok(None) => return None,
      | Ok(Some(count)) => count,
      | Err(error) => return Some(TcpConnectionEvent::ErrorClosed(error)),
    };
    self.is_reading = false;
    if count > 0 {
      self.reporter.report(TcpConnectionEvent::Received(buffer[..count].to_vec()));
      return None;
    }
    self.has_peer_ended = true;
    if self.has_output_ended {
      return Some(TcpConnectionEvent::ConfirmedClosed);
    }
    // `peerSentEOF` replaces a close that waits for a write, and the stream closes again
    // (`TcpConnection.scala:320-325`).
    self.closing = None;
    self.reporter.report(TcpConnectionEvent::PeerClosed);
    None
  }

  /// Carries out a close once the write in flight is done (`TcpConnection.scala:315-344`).
  async fn close_when_written(&mut self) -> Option<TcpConnectionEvent> {
    if self.outbound.is_some() {
      return None;
    }
    if self.closing.take()? != TcpCloseCommand::ConfirmedClose {
      return Some(TcpConnectionEvent::Closed);
    }
    self.has_output_ended = true;
    // Pekko takes every failure for a peer that has closed as well (`TcpConnection.scala:333-339`).
    // Tokio reports none for a peer that has reset the connection, so the next read tells of the reset.
    let is_shut_down = self.socket.stream.shutdown().await.is_ok();
    (self.has_peer_ended || !is_shut_down).then_some(TcpConnectionEvent::ConfirmedClosed)
  }
}

/// `None` when the socket was not ready after all.
fn retry(outcome: IoResult<usize>) -> Result<Option<usize>, PortIoError> {
  match outcome {
    | Ok(count) => Ok(Some(count)),
    | Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => Ok(None),
    | Err(error) => Err(to_port_error(&error)),
  }
}
