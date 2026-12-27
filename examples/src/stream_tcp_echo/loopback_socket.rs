// SPDX-License-Identifier: Apache-2.0

//! A socket of the standard library as the connection stage drives it.

use std::{
  io::{self, ErrorKind, Read, Write},
  net::{Shutdown, TcpStream},
};

use fraktor_stream_port::{
  tcp::{TcpCloseCommand, TcpConnectionEvent, TcpConnectionPort},
  IoErrorKind, PortIoError,
};

const READ_BUFFER_SIZE: usize = 4096;

/// A non-blocking [`TcpStream`]. Each poll does at most one step of the pending write, close, or read.
pub(super) struct LoopbackSocket {
  stream: TcpStream,
  /// The one write in flight, without the bytes the socket has already taken.
  unsent: Option<Vec<u8>>,
  /// Whether the stage has asked for the next `Received`.
  reading: bool,
  peer_closed: bool,
  close: Option<TcpCloseCommand>,
  ended: bool,
}

impl LoopbackSocket {
  pub(super) fn new(stream: TcpStream) -> io::Result<Self> {
    stream.set_nonblocking(true)?;
    Ok(Self { stream, unsent: None, reading: false, peer_closed: false, close: None, ended: false })
  }

  fn poll_write(&mut self) -> io::Result<Option<TcpConnectionEvent>> {
    while let Some(bytes) = self.unsent.as_mut().filter(|bytes| !bytes.is_empty()) {
      let written = self.stream.write(bytes)?;
      if written == 0 {
        return Err(ErrorKind::WriteZero.into());
      }
      bytes.drain(..written);
    }
    // An empty write is the stage's request for an acknowledgement alone.
    Ok(self.unsent.take().map(|_| TcpConnectionEvent::WriteAck))
  }

  fn poll_close(&mut self) -> Option<TcpConnectionEvent> {
    let event = match self.close? {
      | TcpCloseCommand::Close => TcpConnectionEvent::Closed,
      | TcpCloseCommand::Abort => TcpConnectionEvent::Aborted,
      | TcpCloseCommand::ConfirmedClose if self.peer_closed => TcpConnectionEvent::ConfirmedClosed,
      | TcpCloseCommand::ConfirmedClose => return None,
    };
    self.ended = true;
    Some(event)
  }

  fn poll_read(&mut self) -> io::Result<Option<TcpConnectionEvent>> {
    if !self.reading || self.peer_closed {
      return Ok(None);
    }
    let mut buffer = vec![0; READ_BUFFER_SIZE];
    let length = self.stream.read(&mut buffer)?;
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
    if self.ended || self.close.is_some() {
      return Err(PortIoError::new(IoErrorKind::Closed, "the connection is closed"));
    }
    self.unsent = Some(bytes);
    Ok(())
  }

  fn close(&mut self, command: TcpCloseCommand) {
    let direction = match command {
      | TcpCloseCommand::ConfirmedClose => Shutdown::Write,
      | TcpCloseCommand::Close | TcpCloseCommand::Abort => Shutdown::Both,
    };
    // A socket that the peer has already reset cannot be shut down again, and is closed either way.
    self.stream.shutdown(direction).ok();
    self.close = Some(command);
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
