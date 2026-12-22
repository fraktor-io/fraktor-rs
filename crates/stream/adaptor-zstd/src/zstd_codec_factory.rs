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

//! Creates the libzstd contexts and dictionaries.

use fraktor_stream_port::zstd::{
  ZstdCodecFactoryPort, ZstdCompressContextPort, ZstdDecompressContextPort, ZstdDictCompressPort,
};
use fraktor_stream_port::PortIoError;

use crate::{ZstdCompressContext, ZstdDecompressContext, ZstdDictCompress};

/// The zstd codecs of libzstd.
#[derive(Debug, Clone, Copy, Default)]
pub struct ZstdCodecFactory;

impl ZstdCodecFactoryPort for ZstdCodecFactory {
  fn new_compress_context(&self) -> Box<dyn ZstdCompressContextPort> {
    Box::new(ZstdCompressContext::new())
  }

  fn new_dict_compress(&self, dictionary: &[u8], level: i32) -> Result<Box<dyn ZstdDictCompressPort>, PortIoError> {
    Ok(Box::new(ZstdDictCompress::new(dictionary, level)))
  }

  fn new_decompress_context(&self) -> Box<dyn ZstdDecompressContextPort> {
    Box::new(ZstdDecompressContext::new())
  }
}
