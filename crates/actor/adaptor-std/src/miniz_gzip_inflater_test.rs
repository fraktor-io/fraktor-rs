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

use fraktor_actor_port::compression::{GzipInflater, InflateError};
use miniz_oxide::deflate::compress_to_vec;

use super::{Crc32, MinizGzipInflater};

const HEADER: [u8; 10] = [0x1F, 0x8B, 8, 0, 0, 0, 0, 0, 0, 0xFF];

fn framed(deflated: &[u8], payload: &[u8]) -> Vec<u8> {
  let checksum = Crc32::EMPTY.update(payload).value().to_le_bytes();
  [&HEADER, deflated, &checksum, &(payload.len() as u32).to_le_bytes()].concat()
}

fn member(payload: &[u8]) -> Vec<u8> {
  framed(&compress_to_vec(payload, 6), payload)
}

/// Deflate blocks that store `payload` as it is.
fn stored(payload: &[u8], last: bool) -> Vec<u8> {
  let length = payload.len() as u16;
  [&[u8::from(last)][..], &length.to_le_bytes(), &(!length).to_le_bytes(), payload].concat()
}

/// The chunks of a stream, and what comes after the last one.
fn read_all(stream: &[u8], buffer: usize) -> (Vec<Vec<u8>>, Result<(), InflateError>) {
  let mut inflater = MinizGzipInflater::new(stream);
  let mut buffer = vec![0; buffer];
  let mut chunks = Vec::new();
  loop {
    match inflater.read(&mut buffer) {
      | Ok(0) => return (chunks, Ok(())),
      | Ok(length) => chunks.push(buffer[..length].to_vec()),
      | Err(error) => return (chunks, Err(error)),
    }
  }
}

fn payload(length: usize) -> Vec<u8> {
  (0..length).map(|index| (index * index % 251) as u8).collect()
}

#[test]
fn a_read_never_gives_more_than_it_is_asked_for() {
  let payload = payload(200_000);
  let stream = member(&payload);
  for buffer in [1000, 4096, 32 * 1024, 100_000] {
    let (chunks, end) = read_all(&stream, buffer);
    assert_eq!(end, Ok(()), "{buffer}");
    assert!(chunks.iter().all(|chunk| (1..=buffer).contains(&chunk.len())), "{buffer}");
    assert_eq!(chunks.concat(), payload, "{buffer}");
  }
}

#[test]
fn data_may_refer_to_the_whole_history() {
  // The last block, with the fixed codes: three bytes from 32768 bytes back, and the end.
  const THREE_FROM_THE_START_OF_THE_HISTORY: [u8; 5] = [0x03, 0xDE, 0xFF, 0x0F, 0x00];
  for blocks in 1..=5 {
    let mut payload = payload(blocks * 32 * 1024);
    let mut deflated: Vec<u8> = payload.chunks(32 * 1024).flat_map(|block| stored(block, false)).collect();
    deflated.extend(THREE_FROM_THE_START_OF_THE_HISTORY);
    let start = payload.len() - 32 * 1024;
    payload.extend_from_within(start..start + 3);
    let (chunks, end) = read_all(&framed(&deflated, &payload), 4096);
    assert_eq!(end, Ok(()), "{blocks}");
    assert_eq!(chunks.concat(), payload, "{blocks}");
  }
}

#[test]
fn members_that_follow_continue_the_payload() {
  let stream = [member(b"one "), member(b""), member(b"two")].concat();
  assert_eq!(read_all(&stream, 4096), (vec![b"one ".to_vec(), b"two".to_vec()], Ok(())));
}

#[test]
fn bytes_that_are_no_member_are_ignored_behind_one() {
  let whole = member(b"payload");
  let mut unknown_method = whole.clone();
  unknown_method[2] = 7;
  for rest in [&[0][..], &[0; 600], b"no gzip member at all", &unknown_method, &whole[..18]] {
    let stream = [&whole, rest].concat();
    assert_eq!(read_all(&stream, 4096), (vec![b"payload".to_vec()], Ok(())), "{rest:?}");
  }
}

#[test]
fn a_member_that_follows_has_to_be_whole() {
  let whole = member(b"payload");
  let mut damaged = whole.clone();
  *damaged.last_mut().unwrap() ^= 1;
  for (rest, error) in [(&whole[..19], InflateError::Truncated), (&damaged, InflateError::CorruptTrailer)] {
    let stream = [&whole, rest].concat();
    assert_eq!(read_all(&stream, 4096).1, Err(error), "{rest:?}");
  }
}

#[test]
fn every_prefix_of_a_stream_is_truncated() {
  let stream = member(&payload(100));
  for length in 0..stream.len() {
    assert_eq!(read_all(&stream[..length], 4096).1, Err(InflateError::Truncated), "{length} bytes");
  }
}

#[test]
fn damage_is_named() {
  for (at, value, error) in [
    (0, 0, InflateError::NotGzip),
    (2, 7, InflateError::UnsupportedMethod),
    (3, 2, InflateError::CorruptHeader),
    (10, 7, InflateError::CorruptData),
  ] {
    let mut stream = member(b"payload");
    stream[at] = value;
    assert_eq!(read_all(&stream, 4096), (vec![], Err(error)), "byte {at}");
  }
}

#[test]
fn the_payload_comes_before_a_damaged_trailer() {
  let stream = member(b"payload");
  for from_end in 1..=8 {
    let mut stream = stream.clone();
    let at = stream.len() - from_end;
    stream[at] ^= 1;
    let expected = (vec![b"payload".to_vec()], Err(InflateError::CorruptTrailer));
    assert_eq!(read_all(&stream, 4096), expected, "byte {from_end} from the end");
  }
}

/// `Decompression.gunzip` of Pekko counts 1531 bytes of this stream before it meets the damage behind the 2000th:
/// a maximum of 1530 bytes fails with its limit, one of 1531 bytes with the damage.
#[test]
fn the_payload_before_damaged_data_comes_first() {
  let payload = payload(2000);
  let mut deflated = stored(&payload, false);
  deflated.push(7);
  let (chunks, end) = read_all(&framed(&deflated, &payload), 4096);
  assert_eq!(end, Err(InflateError::CorruptData));
  assert_eq!(chunks.concat(), payload[..1531]);
}
