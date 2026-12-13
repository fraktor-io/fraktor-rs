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

//! Byte framing stages (`scaladsl/Framing.scala`, `scaladsl/JsonFraming.scala`,
//! `impl/JsonObjectParser.scala`, #1900).

mod delimiter_framing_stage;
mod framing_error;
mod json_object_parser;
mod json_object_scanner_stage;
mod length_field_framing_stage;
mod partial_object_error;
mod simple_framing_protocol_encoder_stage;

pub use delimiter_framing_stage::DelimiterFramingStage;
pub use framing_error::FramingError;
pub use json_object_parser::JsonObjectParser;
pub use json_object_scanner_stage::JsonObjectScannerStage;
pub use length_field_framing_stage::LengthFieldFramingStage;
pub use partial_object_error::PartialObjectError;
pub use simple_framing_protocol_encoder_stage::SimpleFramingProtocolEncoderStage;
