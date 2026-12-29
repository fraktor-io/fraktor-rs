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

//! The bounded decompression of serialized payloads.

use alloc::{format, string::ToString, vec, vec::Vec};

use fraktor_actor_domain::serialization::decompression::{DecompressionBudget, DecompressionStep};
use fraktor_actor_port::compression::GzipInflater;

use crate::kernel::actor::actor_system::ActorSystem;

use super::{SerializationError, SerializationErrorKind, SerializationSettings};

const BUFFER_SIZE: usize = 1024 * 4;

/// Decompresses the serialized payloads that several wire formats gzip (`Decompression.scala:33-80`).
///
/// A gzip stream expands by up to about three orders of magnitude, so neither its size nor the frame limit of a
/// transport bounds the buffer that its payload is read into.
pub struct Decompression;

impl Decompression {
  /// Returns the `pekko.serialization.max-decompressed-size` of `system` in bytes. A negative number means no
  /// limit, and is the default.
  pub fn max_decompressed_size(system: &ActorSystem) -> i64 {
    system
      .setup()
      .get::<SerializationSettings>()
      .map_or(SerializationSettings::DEFAULT_MAX_DECOMPRESSED_SIZE, |settings| settings.max_decompressed_size)
  }

  /// Reads the payload of a gzip stream, and stops as soon as it has more than `max_decompressed_size` bytes.
  /// A negative maximum applies no limit.
  ///
  /// # Errors
  ///
  /// Returns a `NotSerializable` error when the payload is larger than the maximum, and an `Other` one with the
  /// text of the [`InflateError`](fraktor_actor_port::compression::InflateError) when the stream is damaged.
  pub fn gunzip(inflater: &mut dyn GzipInflater, max_decompressed_size: i64) -> Result<Vec<u8>, SerializationError> {
    let mut budget = DecompressionBudget::new(max_decompressed_size);
    let mut payload = Vec::with_capacity(BUFFER_SIZE);
    let mut buffer = vec![0; BUFFER_SIZE];
    loop {
      let length = inflater
        .read(&mut buffer)
        .map_err(|error| SerializationError::new(SerializationErrorKind::Other, error.to_string()))?;
      if length == 0 {
        return Ok(payload);
      }
      match budget.step(length as u64) {
        | DecompressionStep::Continue(left) => budget = left,
        | DecompressionStep::Exceeded => return Err(Self::too_large(max_decompressed_size)),
      }
      payload.extend_from_slice(&buffer[..length]);
    }
  }

  fn too_large(max_decompressed_size: i64) -> SerializationError {
    SerializationError::new(
      SerializationErrorKind::NotSerializable,
      format!(
        "Compressed message expands to more than the maximum decompressed size of [{max_decompressed_size}] bytes. \
         Configure with 'pekko.serialization.max-decompressed-size'."
      ),
    )
  }
}
