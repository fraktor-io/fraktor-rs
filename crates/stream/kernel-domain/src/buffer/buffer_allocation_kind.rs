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

//! Selected buffer implementation variant (`Buffers.scala:41-51`).

/// Concrete buffer strategy chosen by `BufferSelection::select`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BufferAllocationKind {
  /// Fixed-size array buffer whose capacity is a power of two (`PowerOfTwoFixedSizeBuffer`).
  PowerOfTwoFixed,
  /// Fixed-size array buffer using modulo indexing (`ModuloFixedSizeBuffer`).
  ModuloFixed,
  /// Segmented dynamically-grown bounded queue (`BoundedBuffer`).
  Bounded,
}
