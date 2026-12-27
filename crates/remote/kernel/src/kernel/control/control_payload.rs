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

//! The `required` checks of the control messages (`ArteryControlFormats.proto:18-91`).

use fraktor_remote_kernel_domain::envelope_header::{ControlManifest, KeySet, ProtoField, WireType};

use crate::kernel::envelope::EnvelopeError;

/// A borrowed view of a Protobuf message on the control stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlPayload<'a> {
  /// The original serialized payload.
  Message(&'a [u8]),
  /// A singular embedded message merged across all its occurrences.
  Embedded {
    /// The enclosing message.
    parent: &'a ControlPayload<'a>,
    /// The field number in the enclosing message.
    number: u32,
  },
}

impl<'a> ControlPayload<'a> {
  /// Whether `payload` is a well-formed message of `manifest` with every `required` field,
  /// including those of its nested `UniqueAddress` and `Address`.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] for malformed or incomplete messages.
  pub fn check(manifest: ControlManifest, payload: &'a [u8]) -> Result<(), EnvelopeError> {
    let message = Self::Message(payload);
    message.require(manifest.required_outer())?;
    let from = message.nested(manifest.sender_field());
    from.require(KeySet::UNIQUE_ADDRESS)?;
    from.nested(1).require(KeySet::ADDRESS)?;
    if manifest.has_destination() {
      message.nested(2).require(KeySet::ADDRESS)?;
    }
    if manifest.has_unique_destination() {
      let to = message.nested(2);
      to.require(KeySet::UNIQUE_ADDRESS)?;
      to.nested(1).require(KeySet::ADDRESS)?;
    }
    Ok(())
  }

  /// Calls `visit` with each field and the slice containing it, in wire order.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when a field is malformed.
  pub fn for_each_field(&self, mut visit: impl FnMut(&ProtoField, &'a [u8])) -> Result<(), EnvelopeError> {
    self.visit(&mut visit)
  }

  /// Views the fields of every embedded message with the given field number in wire order.
  #[must_use]
  pub const fn nested(&self, number: u32) -> ControlPayload<'_> {
    ControlPayload::Embedded { parent: self, number }
  }

  /// The value of the last length-delimited scalar field `number`.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when a field is malformed.
  pub fn bytes(&self, number: u32) -> Result<Option<&'a [u8]>, EnvelopeError> {
    let mut found = None;
    self.for_each_field(|field, message| {
      if field.key.field() == number && field.key.wire_type() == WireType::LengthDelimited {
        found = Some(&message[field.value_start..field.value_end]);
      }
    })?;
    Ok(found)
  }

  /// The value of the last varint field `number`.
  ///
  /// # Errors
  ///
  /// [`EnvelopeError::InvalidControlPayload`] when a field is malformed.
  pub fn varint(&self, number: u32) -> Result<Option<u64>, EnvelopeError> {
    let mut found = None;
    self.for_each_field(|field, _| {
      if field.key.field() == number && field.key.wire_type() == WireType::Varint {
        found = Some(field.value);
      }
    })?;
    Ok(found)
  }

  fn require(&self, required: KeySet) -> Result<(), EnvelopeError> {
    let mut keys = KeySet::EMPTY;
    self.for_each_field(|field, _| keys = keys.with(field.key))?;
    if keys.contains_all(required) {
      Ok(())
    } else {
      Err(EnvelopeError::InvalidControlPayload)
    }
  }

  fn visit(&self, visit: &mut dyn FnMut(&ProtoField, &'a [u8])) -> Result<(), EnvelopeError> {
    match self {
      | Self::Message(message) => Self::visit_fields(message, visit),
      | Self::Embedded { parent, number } => {
        let mut nested = Ok(());
        parent.visit(&mut |field, message| {
          if nested.is_ok() && field.key.field() == *number && field.key.wire_type() == WireType::LengthDelimited {
            nested = Self::visit_fields(&message[field.value_start..field.value_end], visit);
          }
        })?;
        nested
      },
    }
  }

  fn visit_fields(message: &'a [u8], visit: &mut dyn FnMut(&ProtoField, &'a [u8])) -> Result<(), EnvelopeError> {
    let mut position = 0;
    while position < message.len() {
      let field = ProtoField::read(message, position).ok_or(EnvelopeError::InvalidControlPayload)?;
      visit(&field, message);
      position = field.value_end;
    }
    Ok(())
  }
}
