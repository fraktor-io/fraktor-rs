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

//! Compression table versions, the window of retained tables, and table lookups
//! (`CompressionTable.scala`, `InboundCompressions.scala:305-374,422-487,523-592`, `CountMinSketch.java:233-244`).

mod compression_index;
mod count_min_bucket;
mod heavy_hitter_capacity;
mod hit_sampler;
mod inbound_table_versions;
mod sketch_dimensions;
mod table_slot;
mod table_version;

#[cfg(test)]
#[path = "compression_table_test.rs"]
mod tests;

pub use compression_index::CompressionIndex;
pub use count_min_bucket::CountMinBucket;
pub use heavy_hitter_capacity::HeavyHitterCapacity;
pub use hit_sampler::HitSampler;
pub use inbound_table_versions::InboundTableVersions;
pub use sketch_dimensions::SketchDimensions;
pub use table_slot::TableSlot;
pub use table_version::TableVersion;
