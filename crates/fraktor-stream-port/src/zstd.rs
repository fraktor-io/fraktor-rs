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

mod codec_factory_port;
mod compress_context_port;
mod compress_progress;
mod decompress_context_port;
mod decompress_progress;
mod dict_compress_port;
mod end_directive;

pub use codec_factory_port::ZstdCodecFactoryPort;
pub use compress_context_port::ZstdCompressContextPort;
pub use compress_progress::ZstdCompressProgress;
pub use decompress_context_port::ZstdDecompressContextPort;
pub use decompress_progress::ZstdDecompressProgress;
pub use dict_compress_port::ZstdDictCompressPort;
pub use end_directive::ZstdEndDirective;
