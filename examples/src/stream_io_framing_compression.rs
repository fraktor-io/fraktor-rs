// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pipelines of the framing, compression and file recipes (`RecipeParseLines.scala:28-46`,
//! `RecipeDecompress.scala:26-38`, `StreamFileDocSpec.scala:58-80`).

mod byte_text;
mod compression_flows;
mod line_file;
mod line_parser;

pub use byte_text::ByteText;
pub use compression_flows::CompressionFlows;
pub use line_file::LineFile;
pub use line_parser::LineParser;
