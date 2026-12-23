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

//! Raw-input and chunk-split property tests for `fraktor-stream-kernel-domain::compression`
//! (`Crc32`, `GzipHeaderDecision`, `GzipFlags`, `GzipTrailerDecision`) and
//! `Compression::gzip_decompress`, matching the stage 10B-2 Lean theorems in
//! `tools/lean/product/StreamDomain/Proofs.lean`.

use std::slice;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::Compression;
use fraktor_stream_adaptor_deflate::MinizDeflateCodecFactory;
use fraktor_stream_kernel::kernel::{
  compression::{Compressor, DataFormatError, GzipCompressor, ZipError, BEST_SPEED},
  error::StreamError,
};
use fraktor_stream_kernel_domain::compression::{Crc32, GzipFlags, GzipHeaderDecision, GzipTrailerDecision};
use fraktor_stream_testkit::testkit::LinearStreamProbe;
use fraktor_testkit_pbt::{
  rng::SplitMix64,
  runner::{PropertyConfig, SequenceRunner},
};

use super::chunk_generators::{
  bs, chunks_to_byte_strings, gen_boundary_u64, gen_raw_byte_chunks, join_chunks, split_bytes_randomly,
};

const GZIP_ID1: u8 = 0x1F;
const GZIP_ID2: u8 = 0x8B;
const DEFLATE_METHOD: u8 = 8;
const FHCRC: u8 = 2;
const FEXTRA: u8 = 4;
const FNAME: u8 = 8;
const FCOMMENT: u8 = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
enum GzipErrorKind {
  Zip(String),
  DataFormat,
  Other(String),
}

fn classify_gzip_error(err: &StreamError) -> GzipErrorKind {
  if let Some(zip) = err.downcast_ref::<ZipError>() {
    GzipErrorKind::Zip(zip.message().to_owned())
  } else if err.downcast_ref::<DataFormatError>().is_some() {
    GzipErrorKind::DataFormat
  } else {
    GzipErrorKind::Other(err.to_string())
  }
}

fn run_gzip_decompress(chunks: &[Vec<u8>], max_bytes_per_chunk: i32) -> Result<Vec<u8>, GzipErrorKind> {
  let stage = Compression::gzip_decompress(max_bytes_per_chunk);
  LinearStreamProbe::<ByteString, ByteString>::from_elements(chunks_to_byte_strings(chunks), vec![stage])
    .run_to_seq()
    .map(|parts| parts.into_iter().flat_map(|part| part.to_vec()).collect())
    .map_err(|err| classify_gzip_error(&err))
}

fn encode_gzip_member(plain: &[u8]) -> Vec<u8> {
  let mut compressor = GzipCompressor::new(&MinizDeflateCodecFactory, BEST_SPEED).expect("gzip compressor");
  let mut out = compressor.compress_and_flush(&bs(plain)).expect("compress").to_vec();
  out.extend_from_slice(&compressor.finish().expect("finish").to_vec());
  out
}

fn decorate_gzip_member_header(rng: &mut SplitMix64, member: &[u8], corrupt_hcrc: bool) -> Vec<u8> {
  // Replace the standard 10-byte header with optional RFC 1952 header fields
  // (`FEXTRA`, `FNAME`, `FCOMMENT`, `FHCRC`) while preserving the deflate body + trailer.
  let mut flags = 0_u8;
  let use_extra = rng.next_bool();
  let use_name = rng.next_bool();
  let use_comment = rng.next_bool();
  let use_hcrc = corrupt_hcrc || rng.next_bool();
  if use_extra {
    flags |= FEXTRA;
  }
  if use_name {
    flags |= FNAME;
  }
  if use_comment {
    flags |= FCOMMENT;
  }
  if use_hcrc {
    flags |= FHCRC;
  }

  let mut header = vec![GZIP_ID1, GZIP_ID2, DEFLATE_METHOD, flags, 0, 0, 0, 0, 0, 255];
  if use_extra {
    let extra_len = rng.next_usize(6);
    header.extend_from_slice(&(extra_len as u16).to_le_bytes());
    header.extend_from_slice(&rng.next_bytes(extra_len));
  }
  if use_name {
    let name_len = rng.next_usize(6);
    for _ in 0..name_len {
      header.push(b'a' + (rng.next_usize(26) as u8));
    }
    header.push(0);
  }
  if use_comment {
    let comment_len = rng.next_usize(6);
    for _ in 0..comment_len {
      header.push(b'A' + (rng.next_usize(26) as u8));
    }
    header.push(0);
  }
  if use_hcrc {
    let mut hcrc = (Crc32::new().update(&header).value() & 0xFFFF) as u16;
    if corrupt_hcrc {
      hcrc ^= 0x0001;
    }
    header.extend_from_slice(&hcrc.to_le_bytes());
  }

  header.extend_from_slice(&member[10..]);
  header
}

fn build_gzip_test_payload(rng: &mut SplitMix64, mode: usize) -> Vec<u8> {
  match mode % 6 {
    | 0 => {
      // Valid single member with optional RFC 1952 header fields.
      let plain_len = rng.next_usize(48);
      let member = encode_gzip_member(&rng.next_bytes(plain_len));
      decorate_gzip_member_header(rng, &member, false)
    },
    | 1 => {
      // Concatenated valid members (2 to 3 members with mixed optional headers).
      let count = 2 + rng.next_usize(2);
      let mut out = Vec::new();
      for _ in 0..count {
        let plain_len = rng.next_usize(24);
        let member = encode_gzip_member(&rng.next_bytes(plain_len));
        out.extend_from_slice(&decorate_gzip_member_header(rng, &member, false));
      }
      out
    },
    | 2 => {
      // Valid deflate member with corrupted header CRC-16 (`FHCRC`).
      let plain_len = rng.next_usize(16);
      let member = encode_gzip_member(&rng.next_bytes(plain_len));
      decorate_gzip_member_header(rng, &member, true)
    },
    | 3 => {
      // Valid deflate member with corrupted CRC-32 or ISIZE trailer.
      let plain_len = rng.next_usize(24);
      let mut member = encode_gzip_member(&rng.next_bytes(plain_len));
      let len = member.len();
      let corrupt_pos = if rng.next_bool() { len - 8 } else { len - 4 };
      member[corrupt_pos] ^= 0x01;
      member
    },
    | 4 => {
      // Header with wrong magic or unsupported compression method.
      let len = 1 + rng.next_usize(14);
      let mut bytes = rng.next_bytes(len);
      if bytes.len() >= 3 && rng.next_bool() {
        bytes[0] = GZIP_ID1;
        bytes[1] = GZIP_ID2;
        bytes[2] = if rng.next_bool() { 7 } else { 0 };
      }
      bytes
    },
    | _ => {
      // Truncated valid gzip member.
      let plain_len = rng.next_usize(24);
      let mut member = encode_gzip_member(&rng.next_bytes(plain_len));
      let keep = rng.next_usize(member.len());
      member.truncate(keep);
      member
    },
  }
}

#[test]
fn crc32_update_is_invariant_under_arbitrary_chunk_splits() {
  // Mirrors `StreamDomain.Proofs.crc32_update_append`.
  let config = PropertyConfig::new("crc32_chunk_split_invariance", 0x1377_C001_0000_0001)
    .with_cases(128)
    .with_steps_per_case(20)
    .with_env_overrides();
  let runner = SequenceRunner::new(config);

  let result = runner.run(
    |rng, steps| gen_raw_byte_chunks(rng, steps, 12),
    |chunks| {
      let joined = join_chunks(chunks);
      let single = Crc32::new().update(&joined);
      let incremental = chunks.iter().fold(Crc32::new(), |acc, chunk| acc.update(chunk));
      if single != incremental || single.value() != incremental.value() {
        return Err(format!(
          "crc32_chunk_split_mismatch: single={:#010x}, incremental={:#010x} over {} chunks",
          single.value(),
          incremental.value(),
          chunks.len()
        ));
      }
      Ok(())
    },
  );
  if let Err(outcome) = result {
    panic!("{outcome}");
  }

  // Also check `update(c, a).update(b) == update(c, a ++ b)` from arbitrary non-initial `Crc32`
  // states.
  let mut rng = SplitMix64::new(0x1377_C002_0000_0001);
  for _ in 0..256 {
    let prefix_len = rng.next_usize(16);
    let a_len = rng.next_usize(24);
    let b_len = rng.next_usize(24);
    let prefix = rng.next_bytes(prefix_len);
    let a = rng.next_bytes(a_len);
    let b = rng.next_bytes(b_len);
    let mut ab = a.clone();
    ab.extend_from_slice(&b);

    let base = Crc32::new().update(&prefix);
    assert_eq!(base.update(&a).update(&b), base.update(&ab));
  }
}

#[test]
fn gzip_header_flags_and_trailer_decisions_match_lean_stage_10b() {
  // Mirrors `StreamDomain.Proofs`:
  // - `gzip_first_magic_matches_iff`
  // - `gzip_second_magic_matches_iff`
  // - `gzip_header_magic_checked_first`
  // - `gzip_header_accept_iff`
  // - `gzip_flag_set_iff`
  // - `gzip_checksum_matches_iff`
  // - `gzip_trailer_accept_iff`
  for byte in 0_u8..=u8::MAX {
    assert_eq!(GzipHeaderDecision::first_magic_matches(byte), byte == GZIP_ID1);
    assert_eq!(GzipHeaderDecision::second_magic_matches(byte), byte == GZIP_ID2);
    let flags = GzipFlags::new(byte);
    assert_eq!(flags.has_header_crc(), byte & FHCRC != 0);
    assert_eq!(flags.has_extra(), byte & FEXTRA != 0);
    assert_eq!(flags.has_name(), byte & FNAME != 0);
    assert_eq!(flags.has_comment(), byte & FCOMMENT != 0);
  }

  let mut rng = SplitMix64::new(0x1377_C003_0000_0001);
  for _ in 0..1024 {
    let id1 = if rng.chance_percent(50) { GZIP_ID1 } else { rng.next_u8() };
    let id2 = if rng.chance_percent(50) { GZIP_ID2 } else { rng.next_u8() };
    let method = if rng.chance_percent(50) { DEFLATE_METHOD } else { rng.next_u8() };
    let decision = GzipHeaderDecision::decide(id1, id2, method);

    if id1 != GZIP_ID1 || id2 != GZIP_ID2 {
      assert_eq!(decision, GzipHeaderDecision::NotGzip, "magic check must precede method check");
    } else if method != DEFLATE_METHOD {
      assert_eq!(decision, GzipHeaderDecision::UnsupportedMethod);
    } else {
      assert_eq!(decision, GzipHeaderDecision::Accept);
    }
    assert_eq!(decision == GzipHeaderDecision::Accept, id1 == GZIP_ID1 && id2 == GZIP_ID2 && method == DEFLATE_METHOD);

    let flags_byte = rng.next_u8();
    let bit = rng.next_u8();
    assert_eq!(GzipFlags::new(flags_byte).is_set(bit), (flags_byte & bit) != 0);

    let crc = rng.next_u32();
    let read_crc = if rng.chance_percent(60) { crc } else { rng.next_u32() };
    let bytes_written = gen_boundary_u64(&mut rng);
    let read_size = if rng.chance_percent(60) { bytes_written as u32 } else { rng.next_u32() };
    assert_eq!(GzipTrailerDecision::checksum_matches(read_crc, crc), read_crc == crc);
    let trailer = GzipTrailerDecision::decide(read_crc, crc, read_size, bytes_written);
    if read_crc != crc {
      assert_eq!(trailer, GzipTrailerDecision::CrcMismatch, "CRC check must precede ISIZE check");
    } else if read_size != (bytes_written as u32) {
      assert_eq!(trailer, GzipTrailerDecision::SizeMismatch);
    } else {
      assert_eq!(trailer, GzipTrailerDecision::Accept);
    }
    assert_eq!(trailer == GzipTrailerDecision::Accept, read_crc == crc && read_size == (bytes_written as u32));
  }
}

#[test]
fn gzip_header_and_member_parsing_is_invariant_under_arbitrary_chunk_splits() {
  let mut rng = SplitMix64::new(0x1377_C004_0000_0001);
  for case in 0..72 {
    let payload = build_gzip_test_payload(&mut rng, case);
    let chunks = split_bytes_randomly(&mut rng, &payload);
    let max_bytes_per_chunk = match case % 3 {
      | 0 => 7,
      | 1 => 64,
      | _ => Compression::MAX_BYTES_PER_CHUNK_DEFAULT,
    };

    let single = run_gzip_decompress(slice::from_ref(&payload), max_bytes_per_chunk);
    let split = run_gzip_decompress(&chunks, max_bytes_per_chunk);
    assert_eq!(
      single,
      split,
      "gzip_chunk_split_mismatch on case {case} (max_chunk={max_bytes_per_chunk}, payload_len={}, chunks={chunks:?})",
      payload.len()
    );
  }

  let config = PropertyConfig::new("gzip_raw_chunk_split_invariance", 0x1377_C005_0000_0001)
    .with_cases(48)
    .with_steps_per_case(10)
    .with_env_overrides();
  let runner = SequenceRunner::new(config);
  let result = runner.run(
    |r, steps| gen_raw_byte_chunks(r, steps, 4),
    |chunks| {
      let joined = join_chunks(chunks);
      let single = run_gzip_decompress(&[joined], 16);
      let split = run_gzip_decompress(chunks, 16);
      if single != split {
        return Err(format!("gzip_raw_chunk_split_mismatch: single={single:?}, split={split:?}"));
      }
      Ok(())
    },
  );
  if let Err(outcome) = result {
    panic!("{outcome}");
  }
}
