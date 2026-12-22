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

//! Creates the native deflate codecs of the gzip and deflate operators (`new Deflater`,
//! `new Inflater`).

use alloc::boxed::Box;

use crate::{DeflaterPort, InflaterPort, PortIoError};

/// The source of deflate compressors and decompressors.
pub trait DeflateCodecFactoryPort: Send + Sync {
  /// A compressor at `level` (0 to 9, or -1 for the default); `nowrap` omits the zlib wrapper.
  ///
  /// # Errors
  /// Returns `InvalidArgument` for a level outside the range (`Deflater(level)`).
  fn new_deflater(&self, level: i32, nowrap: bool) -> Result<Box<dyn DeflaterPort>, PortIoError>;

  /// A decompressor; `nowrap` expects raw deflate data without the zlib wrapper.
  fn new_inflater(&self, nowrap: bool) -> Box<dyn InflaterPort>;
}
