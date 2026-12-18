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

//! Creates the native zstd contexts of the zstd operators.

use alloc::boxed::Box;

use super::{ZstdCompressContextPort, ZstdDecompressContextPort, ZstdDictCompressPort};
use crate::PortIoError;

/// The source of zstd contexts and digested dictionaries.
pub trait ZstdCodecFactoryPort: Send + Sync {
  /// A new compression context (`new ZstdCompressCtx`).
  fn new_compress_context(&self) -> Box<dyn ZstdCompressContextPort>;

  /// Digests `dictionary` at `level` (`new ZstdDictCompress`).
  ///
  /// # Errors
  /// Returns the libzstd failure.
  fn new_dict_compress(&self, dictionary: &[u8], level: i32) -> Result<Box<dyn ZstdDictCompressPort>, PortIoError>;

  /// A new decompression context (`new ZstdDecompressCtx`).
  fn new_decompress_context(&self) -> Box<dyn ZstdDecompressContextPort>;
}
