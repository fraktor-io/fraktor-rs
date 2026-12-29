// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The gzip writer of the tests, `java.util.zip.GZIPOutputStream` in the originals.

use miniz_oxide::deflate::compress_to_vec;

const DEFAULT_LEVEL: u8 = 6;

/// Compresses `bytes` to a gzip stream of one member.
pub fn gzip(bytes: &[u8]) -> Vec<u8> {
  let mut stream = vec![0x1F, 0x8B, 8, 0, 0, 0, 0, 0, 0, 0xFF];
  stream.extend(compress_to_vec(bytes, DEFAULT_LEVEL));
  stream.extend(crc32(bytes).to_le_bytes());
  stream.extend((bytes.len() as u32).to_le_bytes());
  stream
}

/// The CRC-32 of RFC 1952 section 8, written apart from the one under test.
fn crc32(bytes: &[u8]) -> u32 {
  let table: Vec<u32> = (0..256_u32)
    .map(|byte| (0..8).fold(byte, |value, _| if value & 1 == 1 { 0xEDB8_8320 ^ (value >> 1) } else { value >> 1 }))
    .collect();
  !bytes.iter().fold(u32::MAX, |value, byte| table[usize::from(value as u8 ^ byte)] ^ (value >> 8))
}
