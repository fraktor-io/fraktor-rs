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

//! Raw-input and chunk-split property-based tests for `fraktor-stream-kernel-domain`
//! framing, `ByteStringParser`, and gzip header/CRC-32 decisions (#1377, Part of #9).
//!
//! Properties mirror the stage 10B Lean theorems in `tools/lean/product/StreamDomain/Proofs.lean`
//! and run through `fraktor-testkit-pbt` with fixed seeds, shrinking, and deterministic
//! replay while keeping `fraktor-stream-kernel-domain` strictly dependency-free.

mod byte_string_parser_pbt;
mod chunk_generators;
mod framing_pbt;
mod gzip_pbt;
mod negative_controls;
