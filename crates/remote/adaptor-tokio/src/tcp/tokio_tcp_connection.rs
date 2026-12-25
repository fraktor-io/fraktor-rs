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

//! Real-socket `tokio::net::TcpStream` wrapper delegating Artery TCP framing to
//! [`FrameDecoderPort`] (`TcpFraming.scala:41-131`).

use std::io::ErrorKind;
use std::net::SocketAddr;

use fraktor_remote_port::{FrameDecodeError, FrameDecoderPort, FrameSinkPort, RemoteTransportPort};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::{TokioBindConfig, TokioTransportError};

/// Real `tokio::net::TcpStream` implementing [`RemoteTransportPort`] and driving a
/// [`FrameDecoderPort`] for Artery TCP framing.
#[derive(Debug)]
pub struct TokioTcpConnection {
  stream: Option<TcpStream>,
  config: TokioBindConfig,
  outbound: Vec<u8>,
}

impl TokioTcpConnection {
  /// Connects to `addr` using `config`.
  ///
  /// # Errors
  /// Returns [`TokioTransportError::Io`] on connect or `TCP_NODELAY` failure.
  pub async fn connect(addr: SocketAddr, config: &TokioBindConfig) -> Result<Self, TokioTransportError> {
    let stream = TcpStream::connect(addr).await.map_err(|e| TokioTransportError::Io(e.to_string()))?;
    Self::from_stream(stream, config)
  }

  pub(crate) fn from_stream(stream: TcpStream, config: &TokioBindConfig) -> Result<Self, TokioTransportError> {
    stream.set_nodelay(true).map_err(|e| TokioTransportError::Io(e.to_string()))?;
    Ok(Self { stream: Some(stream), config: config.clone(), outbound: Vec::new() })
  }

  /// Returns the bind/framing configuration associated with this connection.
  #[must_use]
  pub const fn config(&self) -> &TokioBindConfig {
    &self.config
  }

  /// Flushes bytes queued via [`RemoteTransportPort::write`] to the async TCP socket.
  ///
  /// # Errors
  /// Returns [`TokioTransportError::Closed`] or [`TokioTransportError::Io`] on failure.
  pub async fn flush_outbound(&mut self) -> Result<(), TokioTransportError> {
    while !self.outbound.is_empty() {
      match self.stream.as_mut().ok_or(TokioTransportError::Closed)?.write(&self.outbound).await {
        | Ok(0) => return self.fail(TokioTransportError::Closed),
        | Ok(n) => drop(self.outbound.drain(..n)),
        | Err(e) if e.kind() == ErrorKind::Interrupted => continue,
        | Err(e) => return self.fail(TokioTransportError::Io(e.to_string())),
      }
    }
    Ok(())
  }

  /// Flushes outbound bytes and shuts down the write half (`ENOTCONN` maps to `Closed`).
  ///
  /// # Errors
  /// Returns [`TokioTransportError::Closed`] if already closed, or [`TokioTransportError::Io`] on error.
  pub async fn shutdown_write(&mut self) -> Result<(), TokioTransportError> {
    self.flush_outbound().await?;
    let stream = self.stream.as_mut().ok_or(TokioTransportError::Closed)?;
    match stream.shutdown().await {
      | Ok(()) => Ok(()),
      | Err(e) if e.kind() == ErrorKind::NotConnected => Err(TokioTransportError::Closed),
      | Err(e) => Err(TokioTransportError::Io(e.to_string())),
    }
  }

  /// Reads from the socket until EOF, delegating Artery TCP framing to `decoder` and delivering
  /// complete frames in order to `sink`.
  ///
  /// # Errors
  /// Returns [`TokioTransportError`] on framing, unknown stream, truncation, or I/O error.
  pub async fn read_frames_into(
    &mut self,
    decoder: &mut impl FrameDecoderPort,
    sink: &mut impl FrameSinkPort,
  ) -> Result<usize, TokioTransportError> {
    let (mut delivered, mut buf) = (0usize, [0u8; 4096]);
    loop {
      let n = self.read_chunk(&mut buf).await?;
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
          return self.fail(map_decode_error(err));
        },
      }
    }
  }

  async fn read_chunk(&mut self, buf: &mut [u8; 4096]) -> Result<usize, TokioTransportError> {
    loop {
      match self.stream.as_mut().ok_or(TokioTransportError::Closed)?.read(buf).await {
        | Ok(n) => return Ok(n),
        | Err(e) if e.kind() == ErrorKind::Interrupted => continue,
        | Err(e) => return self.fail(TokioTransportError::Io(e.to_string())),
      }
    }
  }

  fn fail<T>(&mut self, err: TokioTransportError) -> Result<T, TokioTransportError> {
    self.close();
    Err(err)
  }
}

const fn map_decode_error(err: FrameDecodeError) -> TokioTransportError {
  match err {
    | FrameDecodeError::InvalidMagic => TokioTransportError::InvalidMagic,
    | FrameDecodeError::InvalidFrameLength => TokioTransportError::InvalidFrameLength,
    | FrameDecodeError::FrameTooLarge => TokioTransportError::FrameTooLarge,
    | FrameDecodeError::UnknownStream(id) => TokioTransportError::UnknownStream(id),
    | FrameDecodeError::Truncated => TokioTransportError::Truncated,
  }
}

impl RemoteTransportPort for TokioTcpConnection {
  fn write(&mut self, bytes: &[u8]) {
    if self.stream.is_some() {
      self.outbound.extend_from_slice(bytes);
    }
  }

  fn close(&mut self) {
    self.outbound.clear();
    drop(self.stream.take());
  }
}
