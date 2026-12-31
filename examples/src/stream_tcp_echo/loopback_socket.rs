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

//! A socket of the standard library as the connection stage drives it (`TcpConnection.scala:110-361`).

use std::{
  io::{self, ErrorKind, Read, Write},
  net::{Shutdown, TcpStream},
  time::Duration,
};

use fraktor_stream_port::{
  tcp::{TcpCloseCommand, TcpConnectionEvent, TcpConnectionPort},
  IoErrorKind, PortIoError,
};
use socket2::SockRef;

const READ_BUFFER_SIZE: usize = 4096;

/// A non-blocking [`TcpStream`]. Each poll does at most one step of the pending write, close, or read.
pub struct LoopbackSocket {
  /// `None` after an abort, which resets the connection at once.
  stream: Option<TcpStream>,
  /// The one write in flight, without the bytes the socket has already taken.
  unsent: Option<Vec<u8>>,
  /// Whether the stage has asked for the next `Received`.
  reading: bool,
  peer_closed: bool,
  close: Option<TcpCloseCommand>,
  ended: bool,
}

impl LoopbackSocket {
  /// Takes over a connected `stream`.
  ///
  /// # Errors
  ///
  /// Returns the [`io::Error`] of a socket that cannot become non-blocking.
  pub fn new(stream: TcpStream) -> io::Result<Self> {
    stream.set_nonblocking(true)?;
    Ok(Self { stream: Some(stream), unsent: None, reading: false, peer_closed: false, close: None, ended: false })
  }

  /// Ends the output, or both directions. Every accepted write has been sent by now.
  fn shut_down(&mut self, command: TcpCloseCommand) {
    let Some(stream) = self.stream.as_ref() else {
      return;
    };
    // A socket that refuses to shut down has lost its peer, so no end of the peer is left to wait for
    // (`TcpConnection.scala:334-341`).
    self.peer_closed |= stream.shutdown(Shutdown::Write).is_err();
    if command == TcpCloseCommand::Close {
      // Not `Shutdown::Both`: once the peer has finished, macOS refuses that without ending the output. The
      // same refusal of the input alone changes nothing.
      drop(stream.shutdown(Shutdown::Read));
    }
  }

  /// Drops the write in flight and makes the peer see a reset (`TcpConnection.scala:317-319,372-379`).
  fn reset(&mut self) {
    self.unsent = None;
    if let Some(stream) = self.stream.take() {
      // A socket that refuses the option has been reset by its peer.
      drop(SockRef::from(&stream).set_linger(Some(Duration::ZERO)));
    }
  }

  fn poll_write(&mut self) -> io::Result<Option<TcpConnectionEvent>> {
    let (Some(stream), Some(bytes)) = (self.stream.as_mut(), self.unsent.as_mut()) else {
      return Ok(None);
    };
    while !bytes.is_empty() {
      let written = stream.write(bytes)?;
      if written == 0 {
        return Err(ErrorKind::WriteZero.into());
      }
      bytes.drain(..written);
    }
    // An empty write is the stage's request for an acknowledgement alone.
    self.unsent = None;
    if let Some(command) = self.close {
      self.shut_down(command);
    }
    Ok(Some(TcpConnectionEvent::WriteAck))
  }

  fn poll_close(&mut self) -> Option<TcpConnectionEvent> {
    let event = match self.close? {
      // The write in flight goes first.
      | _ if self.unsent.is_some() => return None,
      | TcpCloseCommand::Close => TcpConnectionEvent::Closed,
      | TcpCloseCommand::Abort => TcpConnectionEvent::Aborted,
      | TcpCloseCommand::ConfirmedClose if self.peer_closed => TcpConnectionEvent::ConfirmedClosed,
      | TcpCloseCommand::ConfirmedClose => return None,
    };
    self.ended = true;
    Some(event)
  }

  fn poll_read(&mut self) -> io::Result<Option<TcpConnectionEvent>> {
    let Some(stream) = self.stream.as_mut().filter(|_| self.reading && !self.peer_closed) else {
      return Ok(None);
    };
    let mut buffer = vec![0; READ_BUFFER_SIZE];
    let length = stream.read(&mut buffer)?;
    if length > 0 {
      self.reading = false;
      buffer.truncate(length);
      return Ok(Some(TcpConnectionEvent::Received(buffer)));
    }
    self.peer_closed = true;
    Ok(self.poll_close().or(Some(TcpConnectionEvent::PeerClosed)))
  }

  /// Turns "not ready" into no event and any other failure into the end of the connection.
  fn settle(&mut self, polled: io::Result<Option<TcpConnectionEvent>>) -> Option<TcpConnectionEvent> {
    polled.unwrap_or_else(|error| {
      if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) {
        return None;
      }
      self.ended = true;
      Some(TcpConnectionEvent::ErrorClosed(PortIoError::new(IoErrorKind::Other, error.to_string())))
    })
  }
}

impl TcpConnectionPort for LoopbackSocket {
  fn write(&mut self, bytes: Vec<u8>) -> Result<(), PortIoError> {
    if self.close == Some(TcpCloseCommand::Abort) {
      return Err(PortIoError::new(IoErrorKind::Other, "the connection was reset"));
    }
    if self.ended || self.close.is_some() {
      return Err(PortIoError::new(IoErrorKind::Closed, "the connection is closed"));
    }
    self.unsent = Some(bytes);
    Ok(())
  }

  fn close(&mut self, command: TcpCloseCommand) {
    // A connection that has ended or was reset takes no more commands (`TcpConnection.scala:346-348,388-394`).
    if self.ended || self.close == Some(TcpCloseCommand::Abort) {
      return;
    }
    self.close = Some(command);
    if command == TcpCloseCommand::Abort {
      self.reset();
    } else if self.unsent.is_none() {
      self.shut_down(command);
    }
  }

  fn resume_reading(&mut self) {
    self.reading = true;
  }

  fn poll_event(&mut self) -> Option<TcpConnectionEvent> {
    if self.ended {
      return None;
    }
    let written = self.poll_write();
    self.settle(written).or_else(|| self.poll_close()).or_else(|| {
      if self.ended {
        return None;
      }
      let read = self.poll_read();
      self.settle(read)
    })
  }
}
