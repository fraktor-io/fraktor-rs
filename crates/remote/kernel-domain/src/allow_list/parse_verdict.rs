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

//! Whether the bytes of a message reach a parser (`ProtobufSerializer.fromBinary`,
//! `ProtobufSerializer.scala:132-151`).

use super::ManifestClass;

/// What becomes of the bytes of a message with a manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseVerdict {
  /// Refused: there is no manifest to choose a parser by.
  NoManifest,
  /// Refused: the manifest names no class.
  UnknownClass,
  /// Refused: the class is not allowed.
  NotAllowed,
  /// Refused: the class is allowed, and has no parser.
  NoParser,
  /// The parser of the class reads the bytes.
  Parses,
}

impl ParseVerdict {
  /// Judges `class`, which has a parser of its own when `has_parser` is set.
  ///
  /// The allow list comes before the parser, so a refused class does not tell whether it has one.
  #[must_use]
  pub const fn of(class: ManifestClass, has_parser: bool) -> Self {
    match class {
      | ManifestClass::Absent => Self::NoManifest,
      | ManifestClass::Unknown => Self::UnknownClass,
      | ManifestClass::Known(standing) => {
        if !standing.is_allowed() {
          Self::NotAllowed
        } else if has_parser {
          Self::Parses
        } else {
          Self::NoParser
        }
      },
    }
  }
}
