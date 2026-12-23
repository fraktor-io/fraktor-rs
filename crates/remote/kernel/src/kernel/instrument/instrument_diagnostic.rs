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

//! What `RemoteInstruments` logs at debug level.

use core::fmt;

use fraktor_remote_kernel_domain::instrument_metadata::InstrumentId;

use super::{InstrumentError, MetadataEntries};

/// Something an instrument missed. The message itself is not affected. `Display` gives the text that
/// Pekko logs at debug level.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstrumentDiagnostic<'a> {
  /// The instrument failed to write its metadata, which the message goes without.
  WriteFailed(InstrumentId, InstrumentError),
  /// The instrument failed to read its metadata.
  ReadFailed(InstrumentId, InstrumentError),
  /// The instrument failed to record a sent message.
  SentFailed(InstrumentId, InstrumentError),
  /// The instrument failed to record a received message.
  ReceivedFailed(InstrumentId, InstrumentError),
  /// The message holds no metadata for the local instrument.
  NoData(InstrumentId),
  /// No local instrument reads the metadata.
  NoLocalMatch(InstrumentId),
  /// There is no local instrument at all.
  NoLocalInstruments(MetadataEntries<'a>),
  /// An entry runs past the frame; the entries behind it are lost.
  Malformed,
}

impl fmt::Display for InstrumentDiagnostic<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::WriteFailed(id, error) => {
        write!(f, "Skipping serialization of RemoteInstrument {} since it failed with {error}", id.value())
      },
      | Self::ReadFailed(id, error) => {
        write!(f, "Skipping deserialization of RemoteInstrument {} since it failed with {error}", id.value())
      },
      | Self::SentFailed(id, error) => {
        write!(f, "Message sent in RemoteInstrument {} failed with {error}", id.value())
      },
      | Self::ReceivedFailed(id, error) => {
        write!(f, "Message received in RemoteInstrument {} failed with {error}", id.value())
      },
      | Self::NoData(id) => {
        write!(f, "Skipping local RemoteInstrument {} that has no matching data in the message", id.value())
      },
      | Self::NoLocalMatch(id) => {
        write!(f, "Skipping serialized data in message for RemoteInstrument {} that has no local match", id.value())
      },
      | Self::NoLocalInstruments(entries) => {
        write!(f, "Skipping serialized data in message for RemoteInstrument(s) {entries} that has no local match")
      },
      | Self::Malformed => {
        f.write_str("Skipping further deserialization of remaining RemoteInstruments due to a malformed entry")
      },
    }
  }
}
