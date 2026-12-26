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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TcpFramingSpec.scala`
//! (Pekko v2.0.0) onto `TcpFramingDecoder`.

extern crate fraktor_remote_testkit;

use std::time::{SystemTime, UNIX_EPOCH};

use fraktor_remote_kernel::kernel::framing::{ChunkOutcome, FramingError, TcpFramingDecoder};
use fraktor_remote_kernel_domain::framing::{FrameLength, FrameLimits, StreamId, TcpMagic};
use fraktor_remote_port::FrameSinkPort;

const MAGIC: TcpMagic = TcpMagic::DEFAULT;
const ACCEPTED: [TcpMagic; 2] = [TcpMagic::DEFAULT, TcpMagic::LEGACY];
const MAX_FRAME_SIZE: u32 = 256 * 1024;
const MAX_LARGE_FRAME_SIZE: u32 = MAX_FRAME_SIZE * 2;
const PAYLOAD5: [u8; 5] = [1, 2, 3, 4, 5];

type Frames = Vec<(StreamId, Vec<u8>)>;

#[derive(Default)]
struct Sink(Frames);

impl FrameSinkPort for Sink {
  fn on_frame(&mut self, stream_id: u8, frame: &[u8]) {
    self.0.push((StreamId::from_byte(stream_id).expect("validated stream id"), frame.to_vec()));
  }
}

/// `new TcpFraming(acceptedMagic)`: both maxima default to `Int.MaxValue`.
fn framing() -> TcpFramingDecoder {
  TcpFramingDecoder::new(&ACCEPTED, FrameLimits::new(i32::MAX as u32, i32::MAX as u32))
}

fn bounded_framing() -> TcpFramingDecoder {
  TcpFramingDecoder::new(&ACCEPTED, FrameLimits::new(MAX_FRAME_SIZE, i32::MAX as u32))
}

fn per_stream_bounded_framing() -> TcpFramingDecoder {
  TcpFramingDecoder::new(&ACCEPTED, FrameLimits::new(MAX_FRAME_SIZE, MAX_LARGE_FRAME_SIZE))
}

fn connection_header(magic: TcpMagic, stream: StreamId) -> Vec<u8> {
  magic.connection_header(stream).to_vec()
}

fn frame_bytes(number_of_frames: usize) -> Vec<u8> {
  let mut bytes = Vec::new();
  for _ in 0..number_of_frames {
    bytes.extend_from_slice(&FrameLength::encode_header(PAYLOAD5.len() as u32));
    bytes.extend_from_slice(&PAYLOAD5);
  }
  bytes
}

/// `Source(chunks).via(framing).runWith(Sink.seq)`: every chunk is offered, every frame taken,
/// and the input then ends.
fn run(mut decoder: TcpFramingDecoder, chunks: &[Vec<u8>]) -> Result<Frames, FramingError> {
  let mut sink = Sink::default();
  for chunk in chunks {
    while decoder.offer(chunk)? == ChunkOutcome::Deferred {
      decoder.drain_to(&mut sink)?;
    }
    decoder.drain_to(&mut sink)?;
  }
  decoder.end_of_input()?;
  decoder.drain_to(&mut sink)?;
  decoder.end_of_input()?;
  Ok(sink.0)
}

fn concat(parts: &[&[u8]]) -> Vec<u8> {
  parts.concat()
}

#[test]
fn grab_stream_id_from_connection_header() {
  let bytes = concat(&[&connection_header(MAGIC, StreamId::Ordinary), &frame_bytes(1)]);
  let frames = run(framing(), &[bytes]).expect("frames");
  assert_eq!(frames[0].0, StreamId::Ordinary);
}

#[test]
fn grab_stream_id_from_connection_header_in_single_chunk() {
  let frames = run(framing(), &[connection_header(MAGIC, StreamId::Control), frame_bytes(1)]).expect("frames");
  assert_eq!(frames[0].0, StreamId::Control);
}

#[test]
fn reject_invalid_magic() {
  assert_eq!(run(framing(), &[frame_bytes(2)]), Err(FramingError::InvalidMagic));
}

#[test]
fn include_stream_id_in_each_frame() {
  let bytes = concat(&[&connection_header(MAGIC, StreamId::Large), &frame_bytes(3)]);
  let frames = run(framing(), &[bytes]).expect("frames");
  assert_eq!(frames.iter().map(|frame| frame.0).collect::<Vec<_>>(), [StreamId::Large; 3]);
}

#[test]
fn parse_frames_from_random_chunks() {
  let number_of_frames = 100;
  let bytes = concat(&[&connection_header(MAGIC, StreamId::Large), &frame_bytes(number_of_frames)]);
  let seed = SystemTime::now().duration_since(UNIX_EPOCH).expect("clock").as_millis() as u64 | 1;
  let mut state = seed;
  let mut chunks = Vec::new();
  let mut remaining = bytes.as_slice();
  while !remaining.is_empty() {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    let chunk_size = (state % remaining.len() as u64) as usize + 1;
    chunks.push(remaining[..chunk_size].to_vec());
    remaining = &remaining[chunk_size..];
  }
  let frames = run(framing(), &chunks).unwrap_or_else(|error| panic!("Random chunks seed: {seed}: {error:?}"));
  assert_eq!(frames.len(), number_of_frames, "Random chunks seed: {seed}");
  for (stream, payload) in frames {
    assert_eq!((stream, payload.as_slice()), (StreamId::Large, PAYLOAD5.as_slice()), "Random chunks seed: {seed}");
  }
}

#[test]
fn reject_a_frame_that_exceeds_the_maximum_frame_size() {
  let bytes = concat(&[&connection_header(MAGIC, StreamId::Ordinary), &FrameLength::encode_header(MAX_FRAME_SIZE + 1)]);
  assert!(matches!(run(bounded_framing(), &[bytes]), Err(FramingError::FrameLength(_))));
}

#[test]
fn reject_a_frame_with_a_negative_declared_length() {
  let bytes = concat(&[&connection_header(MAGIC, StreamId::Ordinary), &FrameLength::encode_header(u32::MAX)]);
  assert!(matches!(run(bounded_framing(), &[bytes]), Err(FramingError::FrameLength(_))));
}

#[test]
fn accept_a_frame_at_exactly_the_maximum_frame_size() {
  let payload = vec![7_u8; MAX_FRAME_SIZE as usize];
  let bytes =
    concat(&[&connection_header(MAGIC, StreamId::Ordinary), &FrameLength::encode_header(MAX_FRAME_SIZE), &payload]);
  let frames = run(bounded_framing(), &[bytes]).expect("frames");
  assert_eq!(frames[0].1.len(), MAX_FRAME_SIZE as usize);
}

#[test]
fn accept_on_the_large_message_stream_a_frame_over_the_ordinary_maximum_but_within_the_large_maximum() {
  let length = MAX_FRAME_SIZE + 1;
  let payload = vec![7_u8; length as usize];
  let bytes = concat(&[&connection_header(MAGIC, StreamId::Large), &FrameLength::encode_header(length), &payload]);
  let frames = run(per_stream_bounded_framing(), &[bytes]).expect("frames");
  assert_eq!((frames[0].1.len(), frames[0].0), (length as usize, StreamId::Large));
}

#[test]
fn reject_on_the_ordinary_stream_a_frame_over_the_ordinary_maximum_even_though_it_is_within_the_large_maximum() {
  let length = MAX_FRAME_SIZE + 1;
  let payload = vec![7_u8; length as usize];
  let bytes = concat(&[&connection_header(MAGIC, StreamId::Ordinary), &FrameLength::encode_header(length), &payload]);
  assert!(matches!(run(per_stream_bounded_framing(), &[bytes]), Err(FramingError::FrameLength(_))));
}

#[test]
fn report_truncated_frames() {
  let bytes = concat(&[&connection_header(MAGIC, StreamId::Large), &frame_bytes(3)[1..]]);
  assert_eq!(run(framing(), &[bytes]), Err(FramingError::Truncated));
}

#[test]
fn work_with_empty_stream() {
  assert_eq!(run(framing(), &[]), Ok(Vec::new()));
}

#[test]
fn use_default_pekk_magic() {
  assert_eq!(TcpMagic::DEFAULT.bytes(), *b"PEKK");
}

#[test]
fn accept_custom_magic() {
  let custom_magic = TcpMagic::new(*b"TEST");
  let decoder = TcpFramingDecoder::new(&[custom_magic], FrameLimits::new(i32::MAX as u32, i32::MAX as u32));
  let bytes = concat(&[&connection_header(custom_magic, StreamId::Ordinary), &frame_bytes(1)]);
  let frames = run(decoder, &[bytes]).expect("frames");
  assert_eq!(frames[0].0, StreamId::Ordinary);
}

#[test]
fn reject_wrong_magic() {
  let bytes = concat(&[&connection_header(TcpMagic::new(*b"WRON"), StreamId::Ordinary), &frame_bytes(1)]);
  assert_eq!(run(framing(), &[bytes]), Err(FramingError::InvalidMagic));
}

#[test]
fn accept_legacy_akka_magic() {
  let bytes = concat(&[&connection_header(TcpMagic::LEGACY, StreamId::Ordinary), &frame_bytes(1)]);
  let frames = run(framing(), &[bytes]).expect("frames");
  assert_eq!(frames[0].0, StreamId::Ordinary);
}
