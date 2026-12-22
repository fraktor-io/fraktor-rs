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

//! The slice of a zstd dictionary (`ZstdDictionaryImpl.scala:32-36`, `io_compression.qnt`
//! `dictionarySliceValid`).

/// The bounds check of a dictionary slice.
pub struct DictionarySlice;

impl DictionarySlice {
  /// Returns `true` when `length` bytes from `offset` lie inside a dictionary of `size` bytes.
  #[must_use]
  pub const fn is_within(offset: i32, length: i32, size: i32) -> bool {
    offset >= 0 && length >= 0 && size >= 0 && (offset as i64) <= (size as i64) - (length as i64)
  }
}
