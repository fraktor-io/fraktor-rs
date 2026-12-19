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

//! Real-socket `std::net::TcpStream` wrapper with Artery TCP framing and EOF semantics.

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::time::Duration;

use fraktor_remote_port::{FrameSinkPort, RemoteTransportPort};

use crate::tcp::{TcpBindConfig, TcpTransportError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
  Magic,
  StreamId,
  Length,
  Body,
}

/// Real `std::net::TcpStream` implementing [`RemoteTransportPort`] and Artery TCP framing.
#[derive(Debug)]
pub struct StdTcpConnection {
  stream: Option<TcpStream>,
  config: TcpBindConfig,
  phase: Phase,
  buf4: [u8; 4],
  buf4_len: usize,
  stream_id: Option<u8>,
  declared: usize,
  body: Vec<u8>,
}

impl StdTcpConnection {
  /// Connects to `addr` using `config` for framing validation and outbound magic.
  ///
  /// # Errors
  /// Returns [`TcpTransportError::Io`] on connect or `TCP_NODELAY` failure.
  pub fn connect(addr: SocketAddr, config: &TcpBindConfig) -> Result<Self, TcpTransportError> {
    Self::from_stream(TcpStream::connect(addr).map_err(|e| TcpTransportError::Io(e.to_string()))?, config)
  }

  pub(crate) fn from_stream(stream: TcpStream, config: &TcpBindConfig) -> Result<Self, TcpTransportError> {
    stream.set_nodelay(true).map_err(|e| TcpTransportError::Io(e.to_string()))?;
    let (phase, buf4, body) = (Phase::Magic, [0; 4], Vec::new());
    Ok(Self {
      stream: Some(stream),
      config: config.clone(),
      phase,
      buf4,
      buf4_len: 0,
      stream_id: None,
      declared: 0,
      body,
    })
  }

  /// Sets the socket read timeout.
  ///
  /// # Errors
  /// Returns [`TcpTransportError::Closed`] or [`TcpTransportError::Io`] on failure.
  pub fn set_read_timeout(&self, timeout: Option<Duration>) -> Result<(), TcpTransportError> {
    self
      .stream
      .as_ref()
      .ok_or(TcpTransportError::Closed)?
      .set_read_timeout(timeout)
      .map_err(|e| TcpTransportError::Io(e.to_string()))
  }

  /// Shuts down the write half of the socket so the peer observes EOF.
  ///
  /// Maps `ErrorKind::NotConnected` (`ENOTCONN` when the peer already closed the socket) to
  /// [`TcpTransportError::Closed`] so callers observe a consistent domain error across platforms.
  ///
  /// # Errors
  /// Returns [`TcpTransportError::Closed`] if the connection is already closed, or
  /// [`TcpTransportError::Io`] on any other socket error.
  pub fn shutdown_write(&self) -> Result<(), TcpTransportError> {
    let stream = self.stream.as_ref().ok_or(TcpTransportError::Closed)?;
    match stream.shutdown(Shutdown::Write) {
      | Ok(()) => Ok(()),
      | Err(e) if e.kind() == ErrorKind::NotConnected => Err(TcpTransportError::Closed),
      | Err(e) => Err(TcpTransportError::Io(e.to_string())),
    }
  }

  /// Reads from the socket until EOF, delivering complete frames in order to `sink`.
  ///
  /// # Errors
  /// Returns [`TcpTransportError`] on framing, unknown stream, truncation, or I/O error.
  pub fn read_frames_into(&mut self, sink: &mut impl FrameSinkPort) -> Result<usize, TcpTransportError> {
    let (mut delivered, mut buf) = (0usize, [0u8; 4096]);
    loop {
      let n = self.read_chunk(&mut buf)?;
      if n == 0 {
        return self.finish_at_eof(delivered);
      }
      for &b in &buf[..n] {
        match self.feed_byte(b, sink) {
          | Ok(emitted) => delivered += usize::from(emitted),
          | Err(err) => {
            self.close();
            return Err(err);
          },
        }
      }
    }
  }

  fn read_chunk(&mut self, buf: &mut [u8; 4096]) -> Result<usize, TcpTransportError> {
    loop {
      match self.stream.as_mut().ok_or(TcpTransportError::Closed)?.read(buf) {
        | Ok(n) => return Ok(n),
        | Err(e) if e.kind() == ErrorKind::Interrupted => continue,
        | Err(e) => {
          self.close();
          return Err(TcpTransportError::Io(e.to_string()));
        },
      }
    }
  }

  fn finish_at_eof(&mut self, delivered: usize) -> Result<usize, TcpTransportError> {
    let truncated = self.buf4_len > 0 || self.phase == Phase::Body;
    self.close();
    if truncated {
      Err(TcpTransportError::Truncated)
    } else {
      Ok(delivered)
    }
  }

  fn feed_byte(&mut self, byte: u8, sink: &mut impl FrameSinkPort) -> Result<bool, TcpTransportError> {
    match self.phase {
      | Phase::Magic => self.feed_magic(byte),
      | Phase::StreamId => Ok(self.feed_stream_id(byte)),
      | Phase::Length => self.feed_length(byte, sink),
      | Phase::Body => self.feed_body(byte, sink),
    }
  }

  fn feed_magic(&mut self, byte: u8) -> Result<bool, TcpTransportError> {
    if let Some(m) = self.push4(byte) {
      if !self.config.accepted_magic.contains(&m) {
        return Err(TcpTransportError::InvalidMagic);
      }
      self.phase = Phase::StreamId;
    }
    Ok(false)
  }

  fn feed_stream_id(&mut self, byte: u8) -> bool {
    self.stream_id = Some(byte);
    self.phase = Phase::Length;
    false
  }

  fn feed_length(&mut self, byte: u8, sink: &mut impl FrameSinkPort) -> Result<bool, TcpTransportError> {
    let Some(raw) = self.push4(byte) else { return Ok(false) };
    let len = usize::try_from(i32::from_le_bytes(raw)).map_err(|_| TcpTransportError::InvalidFrameLength)?;
    let max = if self.stream_id == Some(3) { self.config.max_large_frame_size } else { self.config.max_frame_size };
    if len > max {
      return Err(TcpTransportError::FrameTooLarge);
    }
    self.declared = len;
    self.body.clear();
    if len == 0 {
      self.deliver(sink)
    } else {
      self.phase = Phase::Body;
      Ok(false)
    }
  }

  fn feed_body(&mut self, byte: u8, sink: &mut impl FrameSinkPort) -> Result<bool, TcpTransportError> {
    self.body.push(byte);
    if self.body.len() == self.declared {
      self.deliver(sink)
    } else {
      Ok(false)
    }
  }

  fn push4(&mut self, byte: u8) -> Option<[u8; 4]> {
    self.buf4[self.buf4_len] = byte;
    self.buf4_len += 1;
    if self.buf4_len < 4 {
      return None;
    }
    self.buf4_len = 0;
    Some(self.buf4)
  }

  fn deliver(&mut self, sink: &mut impl FrameSinkPort) -> Result<bool, TcpTransportError> {
    let sid = self.stream_id.ok_or(TcpTransportError::Truncated)?;
    if !(1..=3).contains(&sid) {
      self.body.clear();
      return Err(TcpTransportError::UnknownStream(sid));
    }
    sink.on_frame(sid, &self.body);
    self.body.clear();
    self.declared = 0;
    self.phase = Phase::Length;
    Ok(true)
  }
}

impl RemoteTransportPort for StdTcpConnection {
  fn write(&mut self, bytes: &[u8]) {
    if self.stream.as_mut().is_some_and(|s| s.write_all(bytes).is_err()) {
      self.close();
    }
  }
  fn close(&mut self) {
    self.body.clear();
    self.buf4_len = 0;
    self.declared = 0;
    if let Some(s) = self.stream.take() {
      drop(s.shutdown(Shutdown::Both));
    }
  }
}
