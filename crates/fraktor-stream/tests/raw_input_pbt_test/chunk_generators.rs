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

//! Deterministic fixed-seed raw-input and chunk-split generators built on `fraktor-testkit-pbt`.

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_testkit_pbt::rng::SplitMix64;

/// Converts a byte slice into a `ByteString`.
pub(super) fn bs(bytes: &[u8]) -> ByteString {
  ByteString::from_array(bytes, 0, bytes.len())
}

/// Converts a sequence of raw byte chunks into `ByteString` elements.
pub(super) fn chunks_to_byte_strings(chunks: &[Vec<u8>]) -> Vec<ByteString> {
  chunks.iter().map(|chunk| bs(chunk)).collect()
}

/// Flattens a sequence of byte chunks into one contiguous payload.
pub(super) fn join_chunks(chunks: &[Vec<u8>]) -> Vec<u8> {
  let total: usize = chunks.iter().map(Vec::len).sum();
  let mut joined = Vec::with_capacity(total);
  for chunk in chunks {
    joined.extend_from_slice(chunk);
  }
  joined
}

/// Splits `payload` into arbitrary chunks, covering empty chunks, 1-byte chunks,
/// and multi-chunk boundaries spanning headers, delimiters, and length fields.
pub(super) fn split_bytes_randomly(rng: &mut SplitMix64, payload: &[u8]) -> Vec<Vec<u8>> {
  match rng.next_usize(4) {
    | 0 => split_single_bytes_with_empties(rng, payload),
    | 1 => split_with_random_cuts(rng, payload, 1, 4),
    | 2 => split_with_random_cuts(rng, payload, 0, 12),
    | _ => split_with_leading_and_trailing_empties(rng, payload),
  }
}

/// Splits `payload` into 1-byte chunks with deterministic empty chunks injected.
pub(super) fn split_single_bytes_with_empties(rng: &mut SplitMix64, payload: &[u8]) -> Vec<Vec<u8>> {
  let mut chunks = Vec::with_capacity(payload.len().saturating_mul(2) + 2);
  if rng.next_bool() {
    chunks.push(Vec::new());
  }
  for &byte in payload {
    chunks.push(vec![byte]);
    if rng.chance_percent(25) {
      chunks.push(Vec::new());
    }
  }
  if chunks.is_empty() || rng.chance_percent(30) {
    chunks.push(Vec::new());
  }
  chunks
}

fn split_with_random_cuts(rng: &mut SplitMix64, payload: &[u8], min_chunk: usize, max_chunk: usize) -> Vec<Vec<u8>> {
  let mut chunks = Vec::new();
  let mut pos = 0;
  let span = max_chunk - min_chunk + 1;
  while pos < payload.len() {
    let take = min_chunk + rng.next_usize(span);
    if take == 0 {
      chunks.push(Vec::new());
      if chunks.len() > payload.len().saturating_mul(2) + 8 {
        chunks.push(payload[pos..].to_vec());
        break;
      }
      continue;
    }
    let end = (pos + take).min(payload.len());
    chunks.push(payload[pos..end].to_vec());
    pos = end;
  }
  if chunks.is_empty() {
    chunks.push(Vec::new());
  }
  chunks
}

fn split_with_leading_and_trailing_empties(rng: &mut SplitMix64, payload: &[u8]) -> Vec<Vec<u8>> {
  let mut chunks = vec![Vec::new()];
  if payload.len() <= 1 {
    chunks.push(payload.to_vec());
  } else {
    let cut = 1 + rng.next_usize(payload.len() - 1);
    chunks.push(payload[..cut].to_vec());
    chunks.push(Vec::new());
    chunks.push(payload[cut..].to_vec());
  }
  chunks.push(Vec::new());
  chunks
}

/// Generates `steps` arbitrary raw byte chunks (including empty and 1-byte chunks).
pub(super) fn gen_raw_byte_chunks(rng: &mut SplitMix64, steps: usize, max_chunk_len: usize) -> Vec<Vec<u8>> {
  let mut chunks = Vec::with_capacity(steps);
  for _ in 0..steps {
    let len = if rng.chance_percent(20) {
      0
    } else if rng.chance_percent(35) {
      1
    } else {
      rng.next_usize(max_chunk_len + 1)
    };
    chunks.push(rng.next_bytes(len));
  }
  chunks
}

/// Generates `steps` byte chunks drawn from `alphabet` (including empty and 1-byte chunks).
pub(super) fn gen_alphabet_chunks(
  rng: &mut SplitMix64,
  steps: usize,
  alphabet: &[u8],
  max_chunk_len: usize,
) -> Vec<Vec<u8>> {
  let mut chunks = Vec::with_capacity(steps);
  for _ in 0..steps {
    let len = if rng.chance_percent(20) { 0 } else { 1 + rng.next_usize(max_chunk_len) };
    let mut chunk = Vec::with_capacity(len);
    for _ in 0..len {
      let byte = *rng.choose(alphabet).expect("non-empty alphabet");
      chunk.push(byte);
    }
    chunks.push(chunk);
  }
  chunks
}

/// Draws an `i32` biased toward signed overflow and boundary points.
pub(super) fn gen_boundary_i32(rng: &mut SplitMix64) -> i32 {
  const EDGE_VALUES: &[i32] =
    &[i32::MIN, i32::MIN + 1, -1024, -4, -1, 0, 1, 2, 3, 4, 8, 16, 64, 1024, i32::MAX - 1, i32::MAX];
  if rng.chance_percent(55) {
    *rng.choose(EDGE_VALUES).expect("non-empty edge values")
  } else if rng.chance_percent(50) {
    rng.next_range_i64(-32, 64) as i32
  } else {
    rng.next_u32() as i32
  }
}

/// Draws a `u64` biased toward 32-bit wrap boundaries (`ISIZE mod 2^32`).
pub(super) fn gen_boundary_u64(rng: &mut SplitMix64) -> u64 {
  const EDGE_VALUES: &[u64] =
    &[0, 1, 7, u32::MAX as u64, (u32::MAX as u64) + 1, (u32::MAX as u64) + 8, (1_u64 << 33) + 42, u64::MAX];
  if rng.chance_percent(60) {
    *rng.choose(EDGE_VALUES).expect("non-empty u64 edge values")
  } else {
    rng.next_u64()
  }
}
