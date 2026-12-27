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

//! The sans-IO TCP framing stage (`TcpFraming.scala:73-131`).

use alloc::vec::Vec;
use core::mem;

use fraktor_remote_kernel_domain::framing::{FrameLength, FrameLengthError, FrameLimits, StreamId, TcpMagic};
use fraktor_remote_port::{FrameDecodeError, FrameDecoderPort, FrameSinkPort};

use super::{ChunkOutcome, FrameProgress, FramingError, FramingPhase, InboundFrame};

#[cfg(test)]
#[path = "tcp_framing_decoder_test.rs"]
mod tests;

/// Cuts the frames of one inbound connection from its byte chunks.
///
/// Like the pull-based `ByteStringParser`, a complete frame waits in [`FramingPhase::Ready`]
/// until downstream takes it with [`Self::poll_frame`]. Until downstream releases it with
/// [`Self::consume_frame`], the stage does not pull, so an offered chunk stays upstream.
#[derive(Debug)]
pub struct TcpFramingDecoder {
  accepted: Vec<TcpMagic>,
  limits: FrameLimits,
  phase: FramingPhase,
  magic: [u8; 4],
  magic_len: usize,
  matched_magic: Option<TcpMagic>,
  stream: Option<u8>,
  prefix: [u8; 4],
  prefix_len: usize,
  frame: Option<FrameProgress>,
  body: Option<Vec<u8>>,
  /// The empty buffer of the last released frame; the next frame is read into it.
  spare: Vec<u8>,
  /// The input behind a complete frame. It is empty while the stage reads.
  queued: Vec<u8>,
  /// How much of `queued` has been parsed.
  queued_read: usize,
  input_ended: bool,
}

impl TcpFramingDecoder {
  /// A stage for one connection that accepts the `accepted` magics (`tcp-magic`).
  #[must_use]
  pub fn new(accepted: &[TcpMagic], limits: FrameLimits) -> Self {
    Self {
      accepted: accepted.to_vec(),
      limits,
      phase: FramingPhase::Magic,
      magic: [0; 4],
      magic_len: 0,
      matched_magic: None,
      stream: None,
      prefix: [0; 4],
      prefix_len: 0,
      frame: None,
      body: None,
      spare: Vec::new(),
      queued: Vec::new(),
      queued_read: 0,
      input_ended: false,
    }
  }

  /// Constructs a decoder from raw 4-byte `tcp-magic` prefixes and ordinary/large frame limits.
  #[must_use]
  pub fn from_raw_parts(accepted_magic: &[[u8; 4]], max_frame_size: usize, max_large_frame_size: usize) -> Self {
    let magics: Vec<TcpMagic> = accepted_magic.iter().copied().map(TcpMagic::new).collect();
    let max_ord = u32::try_from(max_frame_size).unwrap_or(u32::MAX);
    let max_large = u32::try_from(max_large_frame_size).unwrap_or(u32::MAX);
    Self::new(&magics, FrameLimits::new(max_ord, max_large))
  }

  /// Offers the next chunk of the connection; bytes past a complete frame stay queued for the
  /// next one.
  ///
  /// # Errors
  ///
  /// The [`FramingError`] that failed the connection; a failed or closed stage drops input.
  pub fn offer(&mut self, chunk: &[u8]) -> Result<ChunkOutcome, FramingError> {
    match self.phase {
      | FramingPhase::Ready | FramingPhase::Emitting => Ok(ChunkOutcome::Deferred),
      | FramingPhase::Closed | FramingPhase::Failed => Ok(ChunkOutcome::Accepted),
      | FramingPhase::Magic | FramingPhase::StreamId | FramingPhase::Length | FramingPhase::Body => {
        let read = self.parse(chunk)?;
        self.queued.extend_from_slice(&chunk[read..]);
        Ok(ChunkOutcome::Accepted)
      },
    }
  }

  /// Routes a complete frame downstream; `None` while no frame is complete.
  ///
  /// # Errors
  /// [`FramingError::UnknownStream`] when a complete frame belongs to an unassigned stream
  /// (`ArteryTcpTransport.scala:337-345`).
  pub fn poll_frame(&mut self) -> Result<Option<InboundFrame<'_>>, FramingError> {
    if !matches!(self.phase, FramingPhase::Ready | FramingPhase::Emitting) {
      return Ok(None);
    }
    let Some(byte) = self.stream else {
      return self.fail(FramingError::Truncated);
    };
    let Some(stream) = StreamId::from_byte(byte) else {
      return self.fail(FramingError::UnknownStream(byte));
    };
    self.phase = FramingPhase::Emitting;
    Ok(self.body.as_deref().map(|bytes| InboundFrame { stream, bytes }))
  }

  /// Releases the frame downstream held and parses the input queued meanwhile.
  ///
  /// # Errors
  ///
  /// The [`FramingError`] the queued input raised.
  pub fn consume_frame(&mut self) -> Result<(), FramingError> {
    if self.phase != FramingPhase::Emitting {
      return Ok(());
    }
    self.phase = FramingPhase::Length;
    self.frame = None;
    self.spare = self.body.take().unwrap_or_default();
    self.spare.clear();
    self.parse_queued()?;
    // ByteStringParser.scala:84-102: once the input ended, the bytes left behind the delivered
    // frame either complete the connection or fail it as truncated.
    if self.input_ended && self.phase != FramingPhase::Ready {
      return self.end_of_input();
    }
    Ok(())
  }

  /// Moves the bytes of the emitted frame out, so that their reader copies nothing.
  pub(crate) fn lend_body(&mut self) -> Vec<u8> {
    self.body.as_mut().map(mem::take).unwrap_or_default()
  }

  /// Takes back the buffer of [`Self::lend_body`] for the frames that follow.
  pub(crate) fn return_body(&mut self, buffer: Vec<u8>) {
    if self.phase == FramingPhase::Emitting {
      self.body = Some(buffer);
    }
  }

  /// Emits every complete frame to `sink`.
  ///
  /// # Errors
  ///
  /// The [`FramingError`] that failed the connection.
  pub fn drain_to(&mut self, sink: &mut impl FrameSinkPort) -> Result<(), FramingError> {
    while let Some(frame) = self.poll_frame()? {
      sink.on_frame(frame.stream.to_byte(), frame.bytes);
      self.consume_frame()?;
    }
    Ok(())
  }

  /// The connection's input ended (`onUpstreamFinish`, `onTruncation`).
  ///
  /// # Errors
  ///
  /// [`FramingError::Truncated`] when it ended inside the magic, a frame header, or a body.
  pub fn end_of_input(&mut self) -> Result<(), FramingError> {
    match self.phase {
      | FramingPhase::Ready | FramingPhase::Emitting => {
        self.input_ended = true;
        Ok(())
      },
      | FramingPhase::Closed | FramingPhase::Failed => Ok(()),
      | FramingPhase::Magic | FramingPhase::StreamId | FramingPhase::Length | FramingPhase::Body => {
        if self.magic_len > 0 || self.prefix_len > 0 || self.phase == FramingPhase::Body {
          self.fail(FramingError::Truncated)
        } else {
          self.stop(FramingPhase::Closed);
          Ok(())
        }
      },
    }
  }

  /// Cancels the connection and releases the partial frame.
  pub fn cancel(&mut self) {
    if !matches!(self.phase, FramingPhase::Closed | FramingPhase::Failed) {
      self.stop(FramingPhase::Closed);
    }
  }

  /// The current parse step.
  #[must_use]
  pub const fn phase(&self) -> FramingPhase {
    self.phase
  }

  /// The accepted magics.
  #[must_use]
  pub fn accepted(&self) -> &[TcpMagic] {
    &self.accepted
  }

  /// The magic bytes read so far.
  #[must_use]
  pub fn magic_progress(&self) -> &[u8] {
    &self.magic[..self.magic_len]
  }

  /// The magic the connection opened with, once accepted.
  #[must_use]
  pub const fn matched_magic(&self) -> Option<TcpMagic> {
    self.matched_magic
  }

  /// The stream byte read from the connection header, before a frame is routed.
  #[must_use]
  pub const fn stream(&self) -> Option<u8> {
    self.stream
  }

  /// The bytes of the frame header read so far.
  #[must_use]
  pub fn length_prefix(&self) -> &[u8] {
    &self.prefix[..self.prefix_len]
  }

  /// The frame being read or emitted.
  #[must_use]
  pub const fn frame(&self) -> Option<FrameProgress> {
    self.frame
  }

  /// Whether the stage holds the buffer of a frame.
  #[must_use]
  pub const fn owns_frame_buffer(&self) -> bool {
    self.body.is_some()
  }

  /// Reads `input` up to the end of the next frame, and returns how much that was.
  fn parse(&mut self, input: &[u8]) -> Result<usize, FramingError> {
    let mut rest = input;
    while self.is_reading() && !rest.is_empty() {
      let read = match self.phase {
        | FramingPhase::Magic => self.read_magic(rest)?,
        | FramingPhase::StreamId => self.read_stream(rest[0]),
        | FramingPhase::Length => self.read_length(rest)?,
        | _ => self.read_body(rest),
      };
      rest = &rest[read..];
    }
    Ok(input.len() - rest.len())
  }

  fn parse_queued(&mut self) -> Result<(), FramingError> {
    let mut queued = mem::take(&mut self.queued);
    // A failure drops the input with the other buffers.
    self.queued_read += self.parse(&queued[self.queued_read..])?;
    if self.queued_read == queued.len() {
      queued.clear();
      self.queued_read = 0;
    }
    self.queued = queued;
    Ok(())
  }

  const fn is_reading(&self) -> bool {
    matches!(self.phase, FramingPhase::Magic | FramingPhase::StreamId | FramingPhase::Length | FramingPhase::Body)
  }

  /// Fills `field` from its byte `filled` on, and returns how many bytes of `input` that took.
  fn fill(field: &mut [u8; 4], filled: &mut usize, input: &[u8]) -> usize {
    let read = input.len().min(field.len() - *filled);
    field[*filled..*filled + read].copy_from_slice(&input[..read]);
    *filled += read;
    read
  }

  fn read_magic(&mut self, input: &[u8]) -> Result<usize, FramingError> {
    let read = Self::fill(&mut self.magic, &mut self.magic_len, input);
    if self.magic_len < TcpMagic::LENGTH {
      return Ok(read);
    }
    let received = TcpMagic::new(self.magic);
    self.magic_len = 0;
    if !received.is_accepted_by(&self.accepted) {
      return self.fail(FramingError::InvalidMagic);
    }
    self.matched_magic = Some(received);
    self.phase = FramingPhase::StreamId;
    Ok(read)
  }

  const fn read_stream(&mut self, byte: u8) -> usize {
    self.stream = Some(byte);
    self.phase = FramingPhase::Length;
    1
  }

  fn read_length(&mut self, input: &[u8]) -> Result<usize, FramingError> {
    let read = Self::fill(&mut self.prefix, &mut self.prefix_len, input);
    if self.prefix_len < FrameLength::WIDTH {
      return Ok(read);
    }
    self.prefix_len = 0;
    let Some(stream) = self.stream else {
      return self.fail(FramingError::Truncated);
    };
    let limit_stream = StreamId::from_byte(stream).unwrap_or(StreamId::Ordinary);
    match FrameLength::decode(self.prefix, self.limits.limit_for(limit_stream)) {
      | Ok(length) => {
        let declared = length.value();
        self.frame = Some(FrameProgress { stream, declared, received: 0 });
        // The body grows with the bytes that arrive; the declared length alone allocates nothing.
        self.body = Some(mem::take(&mut self.spare));
        self.phase = if declared == 0 { FramingPhase::Ready } else { FramingPhase::Body };
        Ok(read)
      },
      | Err(error) => self.fail(FramingError::FrameLength(error)),
    }
  }

  fn read_body(&mut self, input: &[u8]) -> usize {
    let (Some(frame), Some(body)) = (self.frame.as_mut(), self.body.as_mut()) else {
      return input.len();
    };
    let declared = frame.declared as usize;
    let read = input.len().min(declared - body.len());
    let received = body.len() + read;
    if received > body.capacity() {
      // The buffer at most doubles, and never grows beyond the frame.
      let capacity = received.max(body.capacity().saturating_mul(2)).min(declared);
      body.reserve_exact(capacity - body.len());
    }
    body.extend_from_slice(&input[..read]);
    frame.received += read as u32;
    if received == declared {
      self.phase = FramingPhase::Ready;
    }
    read
  }

  fn fail<T>(&mut self, error: FramingError) -> Result<T, FramingError> {
    self.stop(FramingPhase::Failed);
    Err(error)
  }

  fn stop(&mut self, phase: FramingPhase) {
    self.phase = phase;
    self.magic_len = 0;
    self.prefix_len = 0;
    self.frame = None;
    self.body = None;
    self.spare = Vec::new();
    self.queued = Vec::new();
    self.queued_read = 0;
  }
}

const fn map_framing_error(error: FramingError) -> FrameDecodeError {
  match error {
    | FramingError::InvalidMagic => FrameDecodeError::InvalidMagic,
    | FramingError::UnknownStream(id) => FrameDecodeError::UnknownStream(id),
    | FramingError::FrameLength(FrameLengthError::Negative) => FrameDecodeError::InvalidFrameLength,
    | FramingError::FrameLength(FrameLengthError::TooLarge) => FrameDecodeError::FrameTooLarge,
    | FramingError::Truncated => FrameDecodeError::Truncated,
  }
}

impl FrameDecoderPort for TcpFramingDecoder {
  fn offer_and_drain(&mut self, chunk: &[u8], sink: &mut dyn FrameSinkPort) -> Result<usize, FrameDecodeError> {
    let mut delivered = 0usize;
    let mut pending = Some(chunk);
    while let Some(bytes) = pending.take() {
      match self.offer(bytes).map_err(map_framing_error)? {
        | ChunkOutcome::Accepted => {},
        | ChunkOutcome::Deferred => {
          pending = Some(bytes);
        },
      }
      while let Some(frame) = self.poll_frame().map_err(map_framing_error)? {
        sink.on_frame(frame.stream.to_byte(), frame.bytes);
        delivered += 1;
        self.consume_frame().map_err(map_framing_error)?;
      }
    }
    Ok(delivered)
  }

  fn end_of_input(&mut self) -> Result<(), FrameDecodeError> {
    Self::end_of_input(self).map_err(map_framing_error)
  }

  fn cancel(&mut self) {
    Self::cancel(self);
  }
}
