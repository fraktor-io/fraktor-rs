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

//! The inbound decoder stage (`Codecs.scala`, `EnvelopeBufferPool.scala:463-579`).

use alloc::vec::Vec;

use fraktor_remote_kernel_domain::{
  envelope_header::{ControlManifest, FixedHeader},
  framing::FrameLength,
};

use super::{DecodeResult, DecoderPhase, EnvelopeError, EnvelopeHeader, HeaderRef, InboundEnvelope};
use crate::kernel::control::ControlPayload;

/// Decodes one pooled envelope buffer at a time and holds it while downstream handles it.
#[derive(Debug)]
pub struct EnvelopeDecoder {
  phase: DecoderPhase,
  buffer: Option<Vec<u8>>,
  envelope: Option<InboundEnvelope>,
  result: DecodeResult,
}

impl EnvelopeDecoder {
  /// An idle stage.
  #[must_use]
  pub const fn new() -> Self {
    Self { phase: DecoderPhase::Idle, buffer: None, envelope: None, result: DecodeResult::Unread }
  }

  /// Takes the next buffer; while the stage holds one the buffer is handed back.
  ///
  /// # Errors
  ///
  /// The buffer itself when the stage is not idle.
  pub fn acquire(&mut self, buffer: Vec<u8>) -> Result<(), Vec<u8>> {
    if self.phase != DecoderPhase::Idle {
      return Err(buffer);
    }
    self.phase = DecoderPhase::Decoding;
    self.buffer = Some(buffer);
    self.result = DecodeResult::Unread;
    Ok(())
  }

  /// Decodes the held buffer and publishes the envelope; a malformed buffer is released.
  ///
  /// # Errors
  ///
  /// The [`EnvelopeError`] of a malformed envelope, or [`EnvelopeError::NothingToDecode`]
  /// when no buffer waits.
  pub fn decode(&mut self) -> Result<&mut InboundEnvelope, EnvelopeError> {
    let Some(buffer) = self.buffer.take().filter(|_| self.phase == DecoderPhase::Decoding) else {
      return Err(EnvelopeError::NothingToDecode);
    };
    match Self::parse(&buffer) {
      | Ok((header, offset, fixed)) => {
        self.phase = DecoderPhase::Publishing;
        self.result = DecodeResult::Decoded(fixed);
        Ok(self.envelope.insert(InboundEnvelope::new(header, buffer, offset)))
      },
      | Err(error) => {
        self.phase = DecoderPhase::Idle;
        self.result = DecodeResult::Rejected(error);
        Err(error)
      },
    }
  }

  /// Downstream is done with the envelope; its buffer goes back to the pool.
  pub fn finish_delivery(&mut self) -> Option<Vec<u8>> {
    if self.phase != DecoderPhase::Publishing {
      return None;
    }
    self.phase = DecoderPhase::Idle;
    self.envelope.take().map(InboundEnvelope::into_buffer)
  }

  /// Stops the stage and releases any held buffer.
  pub fn close(&mut self) {
    if self.phase != DecoderPhase::Stopped {
      self.phase = DecoderPhase::Stopped;
      self.buffer = None;
      self.envelope = None;
    }
  }

  /// The current phase.
  #[must_use]
  pub const fn phase(&self) -> DecoderPhase {
    self.phase
  }

  /// Whether the stage holds a pooled buffer.
  #[must_use]
  pub const fn owns_buffer(&self) -> bool {
    self.buffer.is_some() || self.envelope.is_some()
  }

  /// The outcome of the last decode.
  #[must_use]
  pub const fn result(&self) -> DecodeResult {
    self.result
  }

  /// The envelope downstream is handling.
  #[must_use]
  pub const fn envelope(&self) -> Option<&InboundEnvelope> {
    self.envelope.as_ref()
  }

  /// Decodes one length-prefixed frame without taking its storage from the pool lease.
  /// The lane deserializer checks the payload after the partitioner has seen the header.
  pub(crate) fn decode_frame(bytes: &[u8]) -> Option<(EnvelopeHeader, usize)> {
    let prefix = bytes.get(..FrameLength::WIDTH)?.try_into().ok()?;
    let length = FrameLength::decode(prefix, i32::MAX as u32).ok()?;
    let body = &bytes[FrameLength::WIDTH..];
    if body.len() != length.value() as usize {
      return None;
    }
    let (header, offset) = EnvelopeHeader::decode(body).ok()?;
    Some((header, FrameLength::WIDTH + offset))
  }

  fn parse(buffer: &[u8]) -> Result<(EnvelopeHeader, usize, FixedHeader), EnvelopeError> {
    let fixed = FixedHeader::decode(buffer).map_err(EnvelopeError::Header)?;
    let (header, offset) = EnvelopeHeader::decode(buffer)?;
    if fixed.serializer == ControlManifest::ARTERY_SERIALIZER {
      let manifest = match &header.manifest {
        | HeaderRef::Literal(text) if text.len() == 1 => ControlManifest::from_byte(text.as_bytes()[0]),
        | _ => None,
      };
      let manifest = manifest.ok_or(EnvelopeError::InvalidControlPayload)?;
      ControlPayload::check(manifest, &buffer[offset..])?;
    }
    Ok((header, offset, fixed))
  }
}

impl Default for EnvelopeDecoder {
  fn default() -> Self {
    Self::new()
  }
}
