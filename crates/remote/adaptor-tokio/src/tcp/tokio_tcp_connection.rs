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

use std::borrow::Cow;
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::io::ErrorKind;
use std::mem;
use std::net::SocketAddr;
use std::sync::Arc;

use fraktor_remote_port::tls::{RemoteTlsEnginePort, TlsError, TlsRecordProcessor};
use fraktor_remote_port::{FrameDecodeError, FrameDecoderPort, FrameSinkPort, RemoteTransportPort};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::TokioTlsHandshake;
use crate::{TokioBindConfig, TokioTransportError};

#[cfg(test)]
#[path = "tokio_tcp_connection_test.rs"]
mod tests;

/// How often `close` reads at most, so that a peer that goes on sending cannot hold it up.
const DRAINED_READS: usize = 16;

/// Real `tokio::net::TcpStream` implementing [`RemoteTransportPort`] and driving a
/// [`FrameDecoderPort`] for Artery TCP framing. With a record processor, everything on the socket is TLS.
pub struct TokioTcpConnection {
  stream: Option<TcpStream>,
  config: TokioBindConfig,
  /// Bytes for the socket, encrypted already when there is a record processor.
  outbound: Vec<u8>,
  tls: Option<Box<dyn TlsRecordProcessor>>,
  /// Plaintext that has been decrypted, and not been read.
  plaintext: Vec<u8>,
  /// The failure that closed the connection, until a caller has got it.
  failure: Option<TlsError>,
}

impl TokioTcpConnection {
  /// Connects to `addr` using `config`.
  ///
  /// # Errors
  /// Returns [`TokioTransportError::Io`] on connect or `TCP_NODELAY` failure, and
  /// [`TokioTransportError::PlaintextRefused`] when the transport of `config` encrypts.
  pub async fn connect(addr: SocketAddr, config: &TokioBindConfig) -> Result<Self, TokioTransportError> {
    if config.transport.is_tls() {
      return Err(TokioTransportError::PlaintextRefused);
    }
    let stream = TcpStream::connect(addr).await.map_err(|e| TokioTransportError::Io(e.to_string()))?;
    Self::from_stream(stream, config)
  }

  /// Connects to `addr`, where the peer is known as `hostname`, and leaves the TLS handshake to the
  /// caller (`ArteryTcpTransport.scala:134-150`).
  ///
  /// # Errors
  /// Returns [`TokioTransportError::Io`] when the connection fails, and [`TokioTransportError::Tls`]
  /// when `engines` creates no record processor.
  pub async fn connect_tls(
    addr: SocketAddr,
    hostname: &str,
    config: &TokioBindConfig,
    engines: &Arc<dyn RemoteTlsEnginePort>,
  ) -> Result<TokioTlsHandshake, TokioTransportError> {
    let stream = TcpStream::connect(addr).await.map_err(|e| TokioTransportError::Io(e.to_string()))?;
    TokioTlsHandshake::client(stream, hostname, addr.port(), config, engines)
  }

  pub(super) fn from_tls(
    stream: TcpStream,
    config: &TokioBindConfig,
    processor: Box<dyn TlsRecordProcessor>,
    plaintext: Vec<u8>,
  ) -> Result<Self, TokioTransportError> {
    Ok(Self { tls: Some(processor), plaintext, ..Self::from_stream(stream, config)? })
  }

  pub(crate) fn from_stream(stream: TcpStream, config: &TokioBindConfig) -> Result<Self, TokioTransportError> {
    stream.set_nodelay(true).map_err(|e| TokioTransportError::Io(e.to_string()))?;
    Ok(Self {
      stream: Some(stream),
      config: config.clone(),
      outbound: Vec::new(),
      tls: None,
      plaintext: Vec::new(),
      failure: None,
    })
  }

  /// Returns the bind/framing configuration associated with this connection.
  #[must_use]
  pub const fn config(&self) -> &TokioBindConfig {
    &self.config
  }

  /// Flushes bytes queued via [`RemoteTransportPort::write`] to the async TCP socket.
  ///
  /// # Errors
  /// Returns [`TokioTransportError::Closed`] or [`TokioTransportError::Io`] on failure, and
  /// [`TokioTransportError::Tls`] when a read that was cancelled did not report the end of the TLS session.
  pub async fn flush_outbound(&mut self) -> Result<(), TokioTransportError> {
    self.report_failure()?;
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

  /// Flushes outbound bytes and shuts down the write half (`ENOTCONN` maps to `Closed`). A TLS peer
  /// gets `close_notify` first.
  ///
  /// # Errors
  /// Returns [`TokioTransportError::Closed`] if already closed, or [`TokioTransportError::Io`] on error, and
  /// [`TokioTransportError::Tls`] when a read that was cancelled did not report the end of the TLS session.
  pub async fn shutdown_write(&mut self) -> Result<(), TokioTransportError> {
    self.report_failure()?;
    if self.stream.is_none() {
      return Err(TokioTransportError::Closed);
    }
    if let Some(processor) = &mut self.tls {
      processor.close_outbound();
      if let Err(error) = processor.take_ciphertext(&mut self.outbound) {
        return self.fail(TokioTransportError::Tls(error));
      }
    }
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
  /// A TLS failure closes the connection also when the caller drops the future while the alert for the peer
  /// is on its way. The next call reports the failure then.
  ///
  /// # Errors
  /// Returns [`TokioTransportError`] on framing, unknown stream, truncation, TLS, or I/O error.
  pub async fn read_frames_into(
    &mut self,
    decoder: &mut impl FrameDecoderPort,
    sink: &mut impl FrameSinkPort,
  ) -> Result<usize, TokioTransportError> {
    let (mut delivered, mut buf) = (0usize, [0u8; 4096]);
    loop {
      let Some(input) = self.read_input(&mut buf).await? else {
        let eof = decoder.end_of_input().map_err(map_decode_error);
        self.close();
        eof?;
        return Ok(delivered);
      };
      match decoder.offer_and_drain(&input, sink) {
        | Ok(count) => delivered += count,
        | Err(err) => {
          decoder.cancel();
          return self.fail(map_decode_error(err));
        },
      }
    }
  }

  /// The next plaintext, or `None` at the end of the input.
  async fn read_input<'a>(&mut self, buf: &'a mut [u8; 4096]) -> Result<Option<Cow<'a, [u8]>>, TokioTransportError> {
    self.report_failure()?;
    loop {
      if self.stream.is_none() {
        return Err(TokioTransportError::Closed);
      }
      if !self.plaintext.is_empty() {
        return Ok(Some(Cow::Owned(mem::take(&mut self.plaintext))));
      }
      if self.tls.is_some() {
        // The answer of the record processor below, also when a read was cancelled while it went out.
        self.flush_outbound().await?;
      }
      if self.tls.as_ref().is_some_and(|processor| processor.is_inbound_done()) {
        return Ok(None);
      }
      let count = self.read_chunk(buf).await?;
      if count == 0 {
        return Ok(None);
      }
      let Some(processor) = &mut self.tls else { return Ok(Some(Cow::Borrowed(&buf[..count]))) };
      let received = processor.receive(&buf[..count], &mut self.plaintext);
      // The answer of the record processor: an alert, or the reply to a key update.
      let answered = processor.take_ciphertext(&mut self.outbound);
      if let Err(error) = received.and(answered) {
        self.fail_with_alert(error).await;
        self.report_failure()?;
      }
    }
  }

  /// Closes the connection because of `error`, and sends the alert in `outbound` as the last thing.
  /// The alert may wait for the peer, so everything else comes first (`TLSActor.scala:364-371`): a caller who
  /// drops this future closes the socket, and finds the failure at the next call.
  async fn fail_with_alert(&mut self, error: TlsError) {
    self.failure = Some(error);
    let (stream, alert) = (self.stream.take(), mem::take(&mut self.outbound));
    self.abort();
    if let Some(mut stream) = stream {
      // The failure counts, whether or not the alert arrives.
      drop(stream.write_all(&alert).await);
    }
  }

  /// Fails with the TLS failure that nobody has got yet.
  fn report_failure(&mut self) -> Result<(), TokioTransportError> {
    self.failure.take().map_or(Ok(()), |error| Err(TokioTransportError::Tls(error)))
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
    self.abort();
    Err(err)
  }

  /// Closes the socket without a word to the peer. Nothing is read or written from then on.
  fn abort(&mut self) {
    self.outbound.clear();
    self.plaintext.clear();
    drop(self.stream.take());
  }

  /// Resets the connection: the peer gets an error instead of an end after half a record.
  fn reset(&mut self) {
    if let Some(stream) = &self.stream {
      // A socket that refuses the option has failed already.
      drop(stream.set_zero_linger());
    }
    self.abort();
  }
}

/// Writes what `stream` takes of `bytes` without waiting, and returns how much that was.
fn write_available(stream: &TcpStream, bytes: &[u8]) -> usize {
  let mut written = 0;
  while written < bytes.len() {
    match stream.try_write(&bytes[written..]) {
      | Ok(count) if count > 0 => written += count,
      | Err(error) if error.kind() == ErrorKind::Interrupted => {},
      | _ => break,
    }
  }
  written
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
    if self.stream.is_none() {
      return;
    }
    let Some(processor) = &mut self.tls else {
      self.outbound.extend_from_slice(bytes);
      return;
    };
    if processor.send(bytes).and_then(|()| processor.take_ciphertext(&mut self.outbound)).is_err() {
      self.abort();
    }
  }

  /// Announces the end to a TLS peer with `close_notify`, and closes the socket. Bytes that have not been
  /// flushed are dropped, and then there is no announcement. It never waits for the peer.
  /// When the socket takes only a part of the announcement, the connection is reset, which also discards
  /// what the peer has not received yet.
  fn close(&mut self) {
    if let (Some(processor), Some(stream), true) = (&mut self.tls, &self.stream, self.outbound.is_empty()) {
      processor.close_outbound();
      if processor.take_ciphertext(&mut self.outbound).is_ok() {
        let written = write_available(stream, &self.outbound);
        if written > 0 && written < self.outbound.len() {
          return self.reset();
        }
      }
      // A socket that closes with unread input resets the connection, and the peer could lose frames.
      // The session tickets of a TLSv1.3 server are such input.
      let mut unread = [0_u8; 4096];
      for _ in 0..DRAINED_READS {
        if !stream.try_read(&mut unread).is_ok_and(|count| count > 0) {
          break;
        }
      }
    }
    self.abort();
  }
}

impl Debug for TokioTcpConnection {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    formatter
      .debug_struct("TokioTcpConnection")
      .field("stream", &self.stream)
      .field("config", &self.config)
      .field("is_tls", &self.tls.is_some())
      .finish_non_exhaustive()
  }
}
