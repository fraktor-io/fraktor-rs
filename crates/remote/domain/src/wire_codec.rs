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

//! The numbers that the remote serializers put on the wire: enum tags, table versions, and lengths of
//! time (`WireFormats.proto:154-167`, `SystemMessageFormats.proto:26-37`,
//! `ContainerFormats.proto:31-35`, `ArteryControlFormats.proto:43,56`).

mod compression_table_version;
mod selection_pattern_tag;
mod system_message_tag;
mod wire_duration;
mod wire_duration_unit;

#[cfg(test)]
#[path = "wire_codec_test.rs"]
mod tests;

pub use compression_table_version::CompressionTableVersion;
pub use selection_pattern_tag::SelectionPatternTag;
pub use system_message_tag::SystemMessageTag;
pub use wire_duration::WireDuration;
pub use wire_duration_unit::WireDurationUnit;
