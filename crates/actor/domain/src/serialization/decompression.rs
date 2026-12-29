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

//! Pure judgments of `Decompression.gunzip` (`Decompression.scala:60-79`): how much it may produce, and which
//! bytes the gzip format of RFC 1952 accepts around the deflate data.

mod crc32;
mod decompression_budget;
mod decompression_step;
mod gzip_header;
mod gzip_trailer;

pub use crc32::Crc32;
pub use decompression_budget::DecompressionBudget;
pub use decompression_step::DecompressionStep;
pub use gzip_header::GzipHeader;
pub use gzip_trailer::GzipTrailer;
