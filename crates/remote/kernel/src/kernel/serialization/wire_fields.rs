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

//! Reads the fields of the remote serializers' Protobuf messages.

use alloc::{format, string::String, vec::Vec};

use fraktor_actor_kernel::kernel::serialization::{SerializationError, SerializationErrorKind};
use fraktor_remote_kernel_domain::envelope_header::WireType;

use crate::kernel::{control::ControlPayload, envelope::EnvelopeError};

/// The fields of one message, named `owner` in the errors.
pub(super) struct WireFields<'p, 'a> {
  owner: &'static str,
  payload: &'p ControlPayload<'a>,
}

impl<'p, 'a> WireFields<'p, 'a> {
  pub(super) const fn new(owner: &'static str, payload: &'p ControlPayload<'a>) -> Self {
    Self { owner, payload }
  }

  /// The error of a message whose content cannot be read.
  pub(super) fn invalid(&self, reason: &str) -> SerializationError {
    SerializationError::new(SerializationErrorKind::NotSerializable, format!("Invalid {}: {reason}", self.owner))
  }

  fn malformed(&self, error: EnvelopeError) -> SerializationError {
    self.invalid(&format!("{error:?}"))
  }

  fn required<T>(&self, name: &str, value: Option<T>) -> Result<T, SerializationError> {
    value.ok_or_else(|| self.invalid(&format!("missing required field [{name}]")))
  }

  pub(super) fn optional_bytes(&self, number: u32) -> Result<Option<&'a [u8]>, SerializationError> {
    self.payload.bytes(number).map_err(|error| self.malformed(error))
  }

  /// Reads every occurrence of a field, in wire order.
  pub(super) fn repeated_bytes(&self, number: u32) -> Result<Vec<&'a [u8]>, SerializationError> {
    let mut found = Vec::new();
    let visit = self.payload.for_each_field(|field, message| {
      if field.key.field() == number && field.key.wire_type() == WireType::LengthDelimited {
        found.push(&message[field.value_start..field.value_end]);
      }
    });
    visit.map_err(|error| self.malformed(error))?;
    Ok(found)
  }

  pub(super) fn bytes(&self, number: u32, name: &str) -> Result<&'a [u8], SerializationError> {
    self.required(name, self.optional_bytes(number)?)
  }

  /// Reads text as `toStringUtf8` does, with U+FFFD for malformed input.
  pub(super) fn optional_text(&self, number: u32) -> Result<Option<String>, SerializationError> {
    Ok(self.optional_bytes(number)?.map(|bytes| String::from_utf8_lossy(bytes).into_owned()))
  }

  pub(super) fn text(&self, number: u32, name: &str) -> Result<String, SerializationError> {
    self.required(name, self.optional_text(number)?)
  }

  pub(super) fn optional_varint(&self, number: u32) -> Result<Option<u64>, SerializationError> {
    self.payload.varint(number).map_err(|error| self.malformed(error))
  }

  pub(super) fn varint(&self, number: u32, name: &str) -> Result<u64, SerializationError> {
    self.required(name, self.optional_varint(number)?)
  }

  /// Reads an `int32` or `uint32` as the JVM's `int`, which keeps its low 32 bits.
  pub(super) fn int(&self, number: u32, name: &str) -> Result<i32, SerializationError> {
    Ok(self.varint(number, name)? as u32 as i32)
  }

  pub(super) fn flag(&self, number: u32, name: &str) -> Result<bool, SerializationError> {
    Ok(self.varint(number, name)? != 0)
  }

  pub(super) fn double(&self, number: u32, name: &str) -> Result<f64, SerializationError> {
    let mut found = None;
    let visit = self.payload.for_each_field(|field, message| {
      if field.key.field() == number && field.key.wire_type() == WireType::Fixed64 {
        found = message[field.value_start..field.value_end].try_into().ok().map(f64::from_le_bytes);
      }
    });
    visit.map_err(|error| self.malformed(error))?;
    self.required(name, found)
  }
}
