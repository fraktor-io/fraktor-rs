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

//! Judgments about persistence slices (`Persistence.scala:462-486`).

#[cfg(test)]
#[path = "slice_test.rs"]
mod tests;

mod persistence_id_hash;
mod slice_ranges;

pub use persistence_id_hash::PersistenceIdHash;
pub use slice_ranges::SliceRanges;

/// The fixed number of slices (`Persistence.scala:462`).
pub const NUMBER_OF_SLICES: usize = 1024;
