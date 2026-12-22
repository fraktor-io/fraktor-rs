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

//! Real-socket `tokio::net::TcpStream` wrapper with Artery TCP framing and EOF semantics.

use std::io::ErrorKind;
use std::net::SocketAddr;

use fraktor_remote_port::{FrameSinkPort, RemoteTransportPort};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::{TokioBindConfig, TokioTransportError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
  Magic,
  StreamId,
  Length,
  Body,
}

/// Real `tokio::net::TcpStream` implementing [`RemoteTransportPort`] and Artery TCP framing.
#[derive(Debug)]
pub struct TokioTcpConnection {
  stream: Option<TcpStream>,
  config: TokioBindConfig,
  outbound: Vec<u8>,
  phase: Phase,
  buf4: [u8; 4],
  buf4_len: usize,
  stream_id: Option<u8>,
  declared: usize,
  body: Vec<u8>,
}

impl TokioTcpConnection {
  /// Connects to `addr` using `config` for framing validation and outbound magic.
  ///
  /// # Errors
  /// Returns [`TokioTransportError::Io`] on connect or `TCP_NODELAY` failure.
  pub async fn connect(addr: SocketAddr, config: &TokioBindConfig) -> Result<Self, TokioTransportError> {
    let stream = TcpStream::connect(addr).await.map_err(|e| TokioTransportError::Io(e.to_string()))?;
    Self::from_stream(stream, config)
  }

  pub(crate) fn from_stream(stream: TcpStream, config: &TokioBindConfig) -> Result<Self, TokioTransportError> {
    stream.set_nodelay(true).map_err(|e| TokioTransportError::Io(e.to_string()))?;
    Ok(Self {
      stream: Some(stream),
      config: config.clone(),
      outbound: Vec::new(),
      phase: Phase::Magic,
      buf4: [0; 4],
      buf4_len: 0,
      stream_id: None,
      declared: 0,
      body: Vec::new(),
    })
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

  /// Reads from the socket until EOF, delivering complete frames in order to `sink`.
  ///
  /// # Errors
  /// Returns [`TokioTransportError`] on framing, unknown stream, truncation, or I/O error.
  pub async fn read_frames_into(&mut self, sink: &mut impl FrameSinkPort) -> Result<usize, TokioTransportError> {
    let (mut delivered, mut buf) = (0usize, [0u8; 4096]);
    loop {
      let n = self.read_chunk(&mut buf).await?;
      if n == 0 {
        return self.finish_at_eof(delivered);
      }
      for &b in &buf[..n] {
        match self.feed_byte(b, sink) {
          | Ok(emitted) => delivered += usize::from(emitted),
          | Err(err) => return self.fail(err),
        }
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

  fn finish_at_eof(&mut self, delivered: usize) -> Result<usize, TokioTransportError> {
    let truncated = self.buf4_len > 0 || self.phase == Phase::Body;
    self.close();
    if truncated {
      Err(TokioTransportError::Truncated)
    } else {
      Ok(delivered)
    }
  }

  fn fail<T>(&mut self, err: TokioTransportError) -> Result<T, TokioTransportError> {
    self.close();
    Err(err)
  }

  fn feed_byte(&mut self, byte: u8, sink: &mut impl FrameSinkPort) -> Result<bool, TokioTransportError> {
    match self.phase {
      | Phase::Magic => self.feed_magic(byte),
      | Phase::StreamId => Ok(self.feed_stream_id(byte)),
      | Phase::Length => self.feed_length(byte, sink),
      | Phase::Body => self.feed_body(byte, sink),
    }
  }

  fn feed_magic(&mut self, byte: u8) -> Result<bool, TokioTransportError> {
    if let Some(m) = self.push4(byte) {
      if !self.config.accepted_magic.contains(&m) {
        return Err(TokioTransportError::InvalidMagic);
      }
      self.phase = Phase::StreamId;
    }
    Ok(false)
  }

  fn feed_stream_id(&mut self, byte: u8) -> bool {
    (self.stream_id, self.phase) = (Some(byte), Phase::Length);
    false
  }

  fn feed_length(&mut self, byte: u8, sink: &mut impl FrameSinkPort) -> Result<bool, TokioTransportError> {
    let Some(raw) = self.push4(byte) else { return Ok(false) };
    let len = usize::try_from(i32::from_le_bytes(raw)).map_err(|_| TokioTransportError::InvalidFrameLength)?;
    let max = if self.stream_id == Some(3) { self.config.max_large_frame_size } else { self.config.max_frame_size };
    if len > max {
      return Err(TokioTransportError::FrameTooLarge);
    }
    (self.declared, self.phase) = (len, Phase::Body);
    self.body.clear();
    if len == 0 {
      self.deliver(sink)
    } else {
      Ok(false)
    }
  }

  fn feed_body(&mut self, byte: u8, sink: &mut impl FrameSinkPort) -> Result<bool, TokioTransportError> {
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

  fn deliver(&mut self, sink: &mut impl FrameSinkPort) -> Result<bool, TokioTransportError> {
    let sid = self.stream_id.ok_or(TokioTransportError::Truncated)?;
    if !(1..=3).contains(&sid) {
      self.body.clear();
      return Err(TokioTransportError::UnknownStream(sid));
    }
    sink.on_frame(sid, &self.body);
    self.body.clear();
    (self.declared, self.phase) = (0, Phase::Length);
    Ok(true)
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
    self.body.clear();
    drop(self.stream.take());
  }
}
