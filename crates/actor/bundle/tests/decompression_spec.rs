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

//! Port of `actor-tests/src/test/scala/org/apache/pekko/serialization/DecompressionSpec.scala`.
//!
//! The typed settings take the place of the configuration text, so `16 KiB` is `16 * 1024`.

use fraktor_actor_adaptor_std::MinizGzipInflater;
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  serialization::{Decompression, SerializationError, SerializationErrorKind, SerializationSettings},
};

use crate::{serialization_support::start, support::gzip};

fn gunzip(compressed: &[u8], max_decompressed_size: i64) -> Result<Vec<u8>, SerializationError> {
  Decompression::gunzip(&mut MinizGzipInflater::new(compressed), max_decompressed_size)
}

fn assert_not_serializable(compressed: &[u8], max_decompressed_size: i64) -> SerializationError {
  let error = gunzip(compressed, max_decompressed_size).expect_err("the payload is over the limit");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable, "{error}");
  error
}

fn configured_maximum(name: &str, max_decompressed_size: i64) -> i64 {
  let settings = SerializationSettings::default().with_max_decompressed_size(max_decompressed_size);
  let system = start(name, ActorSystemSetup::empty().with_setup(settings));
  Decompression::max_decompressed_size(&system)
}

#[test]
fn decompression_must_round_trip_a_payload_within_the_limit() {
  let payload: Vec<u8> = (0..8 * 1024).map(|i| (i % 251) as u8).collect();
  assert_eq!(gunzip(&gzip(&payload), 1024 * 1024).unwrap(), payload);
}

#[test]
fn decompression_must_accept_a_payload_of_exactly_the_limit() {
  assert_eq!(gunzip(&gzip(&[0; 1024]), 1024).unwrap().len(), 1024);
}

#[test]
fn decompression_must_reject_a_payload_one_byte_over_the_limit() {
  assert_not_serializable(&gzip(&[0; 1025]), 1024);
}

#[test]
fn decompression_must_name_the_setting_in_the_failure_so_it_can_be_raised() {
  let error = assert_not_serializable(&gzip(&[0; 64]), 8);
  assert!(error.message().contains("pekko.serialization.max-decompressed-size"), "{error}");
}

#[test]
fn decompression_must_reject_a_highly_compressible_payload_without_decompressing_all_of_it() {
  // 64 MiB of zeros compresses to roughly 64 KiB. Without the bound this allocates the full
  // 64 MiB; with it, reading stops just past the 1 KiB limit.
  let bomb = gzip(&vec![0; 64 * 1024 * 1024]);
  assert!(bomb.len() < 1024 * 1024);
  assert_not_serializable(&bomb, 1024);
}

#[test]
fn decompression_must_apply_no_limit_when_the_maximum_is_negative() {
  // the same payload the boundary tests reject at 1 KiB
  assert_eq!(gunzip(&gzip(&[0; 1025]), -1).unwrap().len(), 1025);
}

#[test]
fn decompression_must_read_the_maximum_from_configuration_unlimited_by_default() {
  let system = start("DecompressionSpec", ActorSystemSetup::empty());
  assert_eq!(Decompression::max_decompressed_size(&system), -1);
}

#[test]
fn decompression_must_read_a_configured_maximum_as_a_size() {
  assert_eq!(configured_maximum("DecompressionSpec-configured", 16 * 1024), 16 * 1024);
}

#[test]
fn decompression_must_read_a_configured_minus_one_as_unlimited() {
  assert_eq!(configured_maximum("DecompressionSpec-negative", -1), -1);
}
