// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Protobuf `ContainerFormats.SelectionEnvelope` representation (`ContainerFormats.proto:23-40`).

use alloc::vec::Vec;

use super::SelectionPathElement;
use crate::kernel::control::ProtoWriter;

/// Serialized `ActorSelection` envelope carrying enclosed payload metadata and path patterns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectionEnvelope {
  enclosed_message: Vec<u8>,
  serializer_id: i32,
  patterns: Vec<SelectionPathElement>,
}

impl SelectionEnvelope {
  /// Constructs a `SelectionEnvelope` with enclosed bytes, serializer ID, and selection patterns.
  #[must_use]
  pub const fn new(enclosed_message: Vec<u8>, serializer_id: i32, patterns: Vec<SelectionPathElement>) -> Self {
    Self { enclosed_message, serializer_id, patterns }
  }

  /// Constructs a `SelectionEnvelope` with an empty payload and serializer ID `0`.
  #[must_use]
  pub const fn from_elements(patterns: Vec<SelectionPathElement>) -> Self {
    Self { enclosed_message: Vec::new(), serializer_id: 0, patterns }
  }

  /// Returns the ordered selection path patterns.
  #[must_use]
  pub fn patterns(&self) -> &[SelectionPathElement] {
    &self.patterns
  }

  /// Encodes this envelope into Protobuf wire format matching `ContainerFormats.SelectionEnvelope`.
  #[must_use]
  pub fn encode_protobuf(&self) -> Vec<u8> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&self.enclosed_message);
    writer.varint::<2>(self.serializer_id as i64 as u64);
    for element in &self.patterns {
      let mut selection = ProtoWriter::new();
      selection.varint::<1>(element.pattern_type_number() as u32 as u64);
      if let Some(matcher) = element.matcher() {
        selection.bytes::<2>(matcher.as_bytes());
      }
      writer.bytes::<3>(&selection.finish());
    }
    writer.finish()
  }
}
