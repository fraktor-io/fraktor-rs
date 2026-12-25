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

//! Minimal `FrameDecoderPort` for the socket tests of this adaptor.
//!
//! The adaptor depends on the port only, so its tests bring a decoder of their own. The kernel
//! `TcpFramingDecoder` replays the same traces in `fraktor-remote-kernel`, and `fraktor-remote`
//! tests it behind real sockets.

use fraktor_remote_port::{FrameDecodeError, FrameDecoderPort, FrameSinkPort};

const LARGE_STREAM_ID: u8 = 3;

pub struct TestFrameDecoder {
  accepted_magic: Vec<[u8; 4]>,
  max_frame_size: usize,
  max_large_frame_size: usize,
  magic_accepted: bool,
  stream_id: Option<u8>,
  buffer: Vec<u8>,
}

impl TestFrameDecoder {
  pub fn new(accepted_magic: &[[u8; 4]], max_frame_size: usize, max_large_frame_size: usize) -> Self {
    Self {
      accepted_magic: accepted_magic.to_vec(),
      max_frame_size,
      max_large_frame_size,
      magic_accepted: false,
      stream_id: None,
      buffer: Vec::new(),
    }
  }

  fn read_header(&mut self) -> Result<Option<u8>, FrameDecodeError> {
    if !self.magic_accepted && self.buffer.len() >= 4 {
      if !self.accepted_magic.iter().any(|magic| self.buffer.starts_with(magic)) {
        return Err(FrameDecodeError::InvalidMagic);
      }
      self.buffer.drain(..4);
      self.magic_accepted = true;
    }
    if self.magic_accepted && self.stream_id.is_none() && !self.buffer.is_empty() {
      self.stream_id = Some(self.buffer.remove(0));
    }
    Ok(self.stream_id)
  }

  fn take_frame(&mut self, stream_id: u8) -> Result<Option<Vec<u8>>, FrameDecodeError> {
    let Some(prefix) = self.buffer.first_chunk::<4>() else {
      return Ok(None);
    };
    let length = usize::try_from(i32::from_le_bytes(*prefix)).map_err(|_| FrameDecodeError::InvalidFrameLength)?;
    let limit = if stream_id == LARGE_STREAM_ID { self.max_large_frame_size } else { self.max_frame_size };
    if length > limit {
      return Err(FrameDecodeError::FrameTooLarge);
    }
    if self.buffer.len() < 4 + length {
      return Ok(None);
    }
    if !(1..=LARGE_STREAM_ID).contains(&stream_id) {
      return Err(FrameDecodeError::UnknownStream(stream_id));
    }
    let frame = self.buffer[4..4 + length].to_vec();
    self.buffer.drain(..4 + length);
    Ok(Some(frame))
  }
}

impl FrameDecoderPort for TestFrameDecoder {
  fn offer_and_drain(&mut self, chunk: &[u8], sink: &mut dyn FrameSinkPort) -> Result<usize, FrameDecodeError> {
    self.buffer.extend_from_slice(chunk);
    let Some(stream_id) = self.read_header()? else {
      return Ok(0);
    };
    let mut delivered = 0;
    while let Some(frame) = self.take_frame(stream_id)? {
      sink.on_frame(stream_id, &frame);
      delivered += 1;
    }
    Ok(delivered)
  }

  fn end_of_input(&mut self) -> Result<(), FrameDecodeError> {
    if !self.buffer.is_empty() {
      return Err(FrameDecodeError::Truncated);
    }
    Ok(())
  }

  fn cancel(&mut self) {
    self.buffer.clear();
  }
}
