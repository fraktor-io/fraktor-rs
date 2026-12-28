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

//! Artery compression tables (`artery/compress/*.scala`, `ArteryTransport.scala:528-578`).

mod advertisement_context;
mod association_compression;
mod compression_message;
mod compression_settings;
mod compression_table;
mod counted_compression;
mod decompression_table;
mod inbound_compression;
mod inbound_compressions;
mod inbound_sampling;
mod outbound_compression;
mod peer_compression;
mod pending_lookups;
mod table_kind;
mod unknown_compression_id;

pub use advertisement_context::AdvertisementContext;
pub use association_compression::AssociationCompression;
pub use compression_message::CompressionMessage;
pub(crate) use compression_settings::CompressionSettings;
pub use compression_table::CompressionTable;
pub use decompression_table::DecompressionTable;
pub use inbound_compression::InboundCompression;
pub use inbound_compressions::InboundCompressions;
pub use inbound_sampling::InboundSampling;
pub use outbound_compression::OutboundCompression;
pub use peer_compression::PeerCompression;
pub(crate) use pending_lookups::PendingLookups;
pub use table_kind::TableKind;
pub use unknown_compression_id::UnknownCompressionId;
