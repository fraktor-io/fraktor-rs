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

//! Zstandard codec ports: the factory, the streaming compress and decompress contexts, the
//! pre-digested compression dictionary, and the progress values those contexts report.

pub mod progress;
mod zstd_codec_factory_port;
mod zstd_compress_context_port;
mod zstd_decompress_context_port;
mod zstd_dict_compress_port;
mod zstd_end_directive;

pub use zstd_codec_factory_port::ZstdCodecFactoryPort;
pub use zstd_compress_context_port::ZstdCompressContextPort;
pub use zstd_decompress_context_port::ZstdDecompressContextPort;
pub use zstd_dict_compress_port::ZstdDictCompressPort;
pub use zstd_end_directive::ZstdEndDirective;
