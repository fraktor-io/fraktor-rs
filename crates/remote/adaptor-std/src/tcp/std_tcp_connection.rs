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

//! Real-socket `std::net::TcpStream` wrapper delegating Artery TCP framing to
//! [`FrameDecoderPort`] (`TcpFraming.scala:41-131`).

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::time::Duration;

use fraktor_remote_port::{FrameDecodeError, FrameDecoderPort, FrameSinkPort, RemoteTransportPort};

use crate::tcp::{TcpBindConfig, TcpTransportError};

/// Real `std::net::TcpStream` implementing [`RemoteTransportPort`] and driving a
/// [`FrameDecoderPort`] for Artery TCP framing.
#[derive(Debug)]
pub struct StdTcpConnection {
  stream: Option<TcpStream>,
  config: TcpBindConfig,
}

impl StdTcpConnection {
  /// Connects to `addr` using `config`.
  ///
  /// # Errors
  /// Returns [`TcpTransportError::Io`] on connect or `TCP_NODELAY` failure.
  pub fn connect(addr: SocketAddr, config: &TcpBindConfig) -> Result<Self, TcpTransportError> {
    Self::from_stream(TcpStream::connect(addr).map_err(|e| TcpTransportError::Io(e.to_string()))?, config)
  }

  pub(crate) fn from_stream(stream: TcpStream, config: &TcpBindConfig) -> Result<Self, TcpTransportError> {
    stream.set_nodelay(true).map_err(|e| TcpTransportError::Io(e.to_string()))?;
    Ok(Self { stream: Some(stream), config: config.clone() })
  }

  /// Returns the bind/framing configuration associated with this connection.
  #[must_use]
  pub const fn config(&self) -> &TcpBindConfig {
    &self.config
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

  /// Reads from the socket until EOF, delegating Artery TCP framing to `decoder` and delivering
  /// complete frames in order to `sink`.
  ///
  /// # Errors
  /// Returns [`TcpTransportError`] on framing, unknown stream, truncation, or I/O error.
  pub fn read_frames_into(
    &mut self,
    decoder: &mut impl FrameDecoderPort,
    sink: &mut impl FrameSinkPort,
  ) -> Result<usize, TcpTransportError> {
    let (mut delivered, mut buf) = (0usize, [0u8; 4096]);
    loop {
      let n = self.read_chunk(&mut buf)?;
      if n == 0 {
        let eof = decoder.end_of_input().map_err(map_decode_error);
        self.close();
        eof?;
        return Ok(delivered);
      }
      match decoder.offer_and_drain(&buf[..n], sink) {
        | Ok(count) => delivered += count,
        | Err(err) => {
          decoder.cancel();
          self.close();
          return Err(map_decode_error(err));
        },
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
}

const fn map_decode_error(err: FrameDecodeError) -> TcpTransportError {
  match err {
    | FrameDecodeError::InvalidMagic => TcpTransportError::InvalidMagic,
    | FrameDecodeError::InvalidFrameLength => TcpTransportError::InvalidFrameLength,
    | FrameDecodeError::FrameTooLarge => TcpTransportError::FrameTooLarge,
    | FrameDecodeError::UnknownStream(id) => TcpTransportError::UnknownStream(id),
    | FrameDecodeError::Truncated => TcpTransportError::Truncated,
  }
}

impl RemoteTransportPort for StdTcpConnection {
  fn write(&mut self, bytes: &[u8]) {
    if self.stream.as_mut().is_some_and(|s| s.write_all(bytes).is_err()) {
      self.close();
    }
  }

  fn close(&mut self) {
    if let Some(s) = self.stream.take() {
      drop(s.shutdown(Shutdown::Both));
    }
  }
}
