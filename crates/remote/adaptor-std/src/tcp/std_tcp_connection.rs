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

use std::borrow::Cow;
use std::fmt::{Debug, Formatter, Result as FmtResult};
use std::io::{ErrorKind, Read, Write};
use std::mem;
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use fraktor_remote_port::tls::{RemoteTlsEnginePort, TlsRecordProcessor};
use fraktor_remote_port::{FrameDecodeError, FrameDecoderPort, FrameSinkPort, RemoteTransportPort};
use socket2::SockRef;

use crate::tcp::{TcpBindConfig, TcpTransportError};
use crate::tls::{read_some, StdTlsHandshake};

#[cfg(test)]
#[path = "std_tcp_connection_test.rs"]
mod tests;

/// How often `close` reads at most, so that a peer that goes on sending cannot hold it up.
const DRAINED_READS: usize = 16;

/// Real `std::net::TcpStream` implementing [`RemoteTransportPort`] and driving a
/// [`FrameDecoderPort`] for Artery TCP framing. With a record processor, everything on the socket is TLS.
pub struct StdTcpConnection {
  stream: Option<TcpStream>,
  config: TcpBindConfig,
  tls: Option<Box<dyn TlsRecordProcessor>>,
  /// Plaintext that has been decrypted, and not been read.
  plaintext: Vec<u8>,
  /// Where the record processor puts its records. It is empty between two writes.
  ciphertext: Vec<u8>,
}

impl StdTcpConnection {
  /// Connects to `addr` using `config`.
  ///
  /// # Errors
  /// Returns [`TcpTransportError::Io`] on connect or `TCP_NODELAY` failure, and
  /// [`TcpTransportError::PlaintextRefused`] when the transport of `config` encrypts.
  pub fn connect(addr: SocketAddr, config: &TcpBindConfig) -> Result<Self, TcpTransportError> {
    if config.transport.is_tls() {
      return Err(TcpTransportError::PlaintextRefused);
    }
    Self::from_stream(TcpStream::connect(addr).map_err(|e| TcpTransportError::Io(e.to_string()))?, config)
  }

  /// Connects to `addr`, where the peer is known as `hostname`, and leaves the TLS handshake to the
  /// caller (`ArteryTcpTransport.scala:134-150`).
  ///
  /// # Errors
  /// Returns [`TcpTransportError::Io`] when the connection fails, and [`TcpTransportError::Tls`]
  /// when `engines` creates no record processor.
  pub fn connect_tls(
    addr: SocketAddr,
    hostname: &str,
    config: &TcpBindConfig,
    engines: &Arc<dyn RemoteTlsEnginePort>,
  ) -> Result<StdTlsHandshake, TcpTransportError> {
    let stream = TcpStream::connect(addr).map_err(|e| TcpTransportError::Io(e.to_string()))?;
    StdTlsHandshake::client(stream, hostname, addr.port(), config, engines)
  }

  pub(crate) fn from_stream(stream: TcpStream, config: &TcpBindConfig) -> Result<Self, TcpTransportError> {
    stream.set_nodelay(true).map_err(|e| TcpTransportError::Io(e.to_string()))?;
    Ok(Self { stream: Some(stream), config: config.clone(), tls: None, plaintext: Vec::new(), ciphertext: Vec::new() })
  }

  pub(crate) fn from_tls(
    stream: TcpStream,
    config: &TcpBindConfig,
    processor: Box<dyn TlsRecordProcessor>,
    plaintext: Vec<u8>,
  ) -> Result<Self, TcpTransportError> {
    Ok(Self { tls: Some(processor), plaintext, ..Self::from_stream(stream, config)? })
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

  /// Shuts down the write half of the socket so the peer observes EOF. A TLS peer takes it as an
  /// ordinary end, too (`scaladsl/Tcp.scala:98-103`); only [`close`](RemoteTransportPort::close) announces it.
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
      let Some(input) = self.read_input(&mut buf)? else {
        let eof = decoder.end_of_input().map_err(map_decode_error);
        self.close();
        eof?;
        return Ok(delivered);
      };
      match decoder.offer_and_drain(&input, sink) {
        | Ok(count) => delivered += count,
        | Err(err) => {
          decoder.cancel();
          self.close();
          return Err(map_decode_error(err));
        },
      }
    }
  }

  /// The next plaintext, or `None` at the end of the input.
  fn read_input<'a>(&mut self, buf: &'a mut [u8; 4096]) -> Result<Option<Cow<'a, [u8]>>, TcpTransportError> {
    let input = self.next_input(buf);
    if input.is_err() {
      self.abort();
    }
    input
  }

  fn next_input<'a>(&mut self, buf: &'a mut [u8; 4096]) -> Result<Option<Cow<'a, [u8]>>, TcpTransportError> {
    loop {
      let stream = self.stream.as_mut().ok_or(TcpTransportError::Closed)?;
      if !self.plaintext.is_empty() {
        return Ok(Some(Cow::Owned(mem::take(&mut self.plaintext))));
      }
      if self.tls.as_ref().is_some_and(|processor| processor.is_inbound_done()) {
        return Ok(None);
      }
      let count = read_some(stream, buf)?;
      if count == 0 {
        return Ok(None);
      }
      let Some(processor) = &mut self.tls else { return Ok(Some(Cow::Borrowed(&buf[..count]))) };
      let received = processor.receive(&buf[..count], &mut self.plaintext);
      // The answer of the record processor: an alert, or the reply to a key update.
      let answered = write_ciphertext(processor.as_mut(), stream, &mut self.ciphertext);
      received.map_err(TcpTransportError::Tls)?;
      answered?;
    }
  }

  /// Closes the socket without a word to the peer.
  fn abort(&mut self) {
    self.plaintext.clear();
    self.ciphertext = Vec::new();
    if let Some(s) = self.stream.take() {
      drop(s.shutdown(Shutdown::Both));
    }
  }

  /// Resets the connection: the peer gets an error instead of an end after half a record.
  fn reset(&mut self) {
    self.plaintext.clear();
    self.ciphertext = Vec::new();
    if let Some(stream) = self.stream.take() {
      // Without `shutdown`, which would end the stream in the ordinary way. A socket that refuses the
      // option has failed already.
      drop(SockRef::from(&stream).set_linger(Some(Duration::ZERO)));
    }
  }
}

/// Sends `close_notify` over a nonblocking `stream`. Returns `false` when only a part of it went out.
fn announce_end(tls: &mut dyn TlsRecordProcessor, stream: &mut TcpStream) -> bool {
  tls.close_outbound();
  let mut announcement = Vec::new();
  if tls.take_ciphertext(&mut announcement).is_err() {
    return true;
  }
  let written = write_available(stream, &announcement);
  written == 0 || written == announcement.len()
}

/// Writes what a nonblocking `stream` takes of `bytes`, and returns how much that was.
fn write_available(stream: &mut TcpStream, bytes: &[u8]) -> usize {
  let mut written = 0;
  while written < bytes.len() {
    match stream.write(&bytes[written..]) {
      | Ok(count) if count > 0 => written += count,
      | Err(error) if error.kind() == ErrorKind::Interrupted => {},
      | _ => break,
    }
  }
  written
}

/// Writes the records that `processor` has ready. `ciphertext` is empty afterwards, whatever the outcome.
fn write_ciphertext(
  processor: &mut dyn TlsRecordProcessor,
  stream: &mut TcpStream,
  ciphertext: &mut Vec<u8>,
) -> Result<(), TcpTransportError> {
  let written = processor
    .take_ciphertext(ciphertext)
    .map_err(TcpTransportError::Tls)
    .and_then(|()| stream.write_all(ciphertext).map_err(|e| TcpTransportError::Io(e.to_string())));
  ciphertext.clear();
  written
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
    let Some(stream) = &mut self.stream else { return };
    let written = match &mut self.tls {
      | Some(processor) => processor
        .send(bytes)
        .map_err(TcpTransportError::Tls)
        .and_then(|()| write_ciphertext(processor.as_mut(), stream, &mut self.ciphertext)),
      | None => stream.write_all(bytes).map_err(|e| TcpTransportError::Io(e.to_string())),
    };
    if written.is_err() {
      self.abort();
    }
  }

  /// Announces the end to a TLS peer with `close_notify`, and closes the socket. It never waits for the
  /// peer: a peer that has stopped reading gets no announcement. When the socket takes only a part of the
  /// announcement, the connection is reset, which also discards what the peer has not received yet.
  fn close(&mut self) {
    if let (Some(processor), Some(stream)) = (&mut self.tls, &mut self.stream) {
      if stream.set_nonblocking(true).is_ok() {
        if !announce_end(processor.as_mut(), stream) {
          return self.reset();
        }
        // A socket that closes with unread input resets the connection, and the peer could lose frames.
        // The session tickets of a TLSv1.3 server are such input.
        let mut unread = [0_u8; 4096];
        for _ in 0..DRAINED_READS {
          if !stream.read(&mut unread).is_ok_and(|count| count > 0) {
            break;
          }
        }
      }
    }
    self.abort();
  }
}

impl Debug for StdTcpConnection {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    formatter
      .debug_struct("StdTcpConnection")
      .field("stream", &self.stream)
      .field("config", &self.config)
      .field("is_tls", &self.tls.is_some())
      .finish_non_exhaustive()
  }
}
