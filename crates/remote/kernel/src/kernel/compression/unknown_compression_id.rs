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

//! A compressed id past the end of a known table (`DecompressionTable.scala:25-30`).

/// The peer named compressed id `index` of a table with only `allocated` entries. Pekko throws
/// `IllegalArgumentException` and the `Decoder` catches it (`Codecs.scala:436-443`), so the kernel
/// returns it instead of panicking on the peer's input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnknownCompressionId {
  /// The compressed id the frame named.
  pub index: u16,
  /// How many ids the table allocated.
  pub allocated: usize,
}
