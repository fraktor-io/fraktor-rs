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

//! The fixed Artery envelope header and the Protobuf wire format of the control messages
//! (`EnvelopeBufferPool.scala:94-116,421-579`, `ArteryControlFormats.proto:18-91`).

mod control_manifest;
mod envelope_header_error;
mod fixed_header;
mod header_tag;
mod key_set;
mod le_word;
mod proto_field;
mod proto_key;
mod varint;
mod varint_read;
mod wire_type;

#[cfg(test)]
#[path = "envelope_header_test.rs"]
mod tests;

pub use control_manifest::ControlManifest;
pub use envelope_header_error::EnvelopeHeaderError;
pub use fixed_header::FixedHeader;
pub use header_tag::HeaderTag;
pub use key_set::KeySet;
pub use le_word::LeWord;
pub use proto_field::ProtoField;
pub use proto_key::ProtoKey;
pub use varint::Varint;
pub use varint_read::VarintRead;
pub use wire_type::WireType;
