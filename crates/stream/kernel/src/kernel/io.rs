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

//! Byte parsing and IO stages (`impl/io/ByteStringParser.scala`, `impl/io/IOSources.scala`,
//! `impl/io/FileOutputStage.scala`, `impl/io/InputStreamSource.scala`,
//! `impl/io/OutputStreamGraphStage.scala`, #1900).

mod byte_reader;
mod byte_string_parser_stage;
mod contiguous_bytes;
mod file_sink_stage;
mod file_source_stage;
mod illegal_argument_error;
mod illegal_state_error;
pub mod input_stream_sink;
mod input_stream_source_stage;
mod io_operation_incomplete_error;
mod io_result;
mod io_result_future;
mod need_more_data;
mod next_parse_step;
mod output_stream_sink_stage;
pub mod output_stream_source;
mod parse_error;
mod parse_result;
mod parse_step;
mod port_call;
pub mod tcp;
pub mod tls;
mod truncation;

pub use byte_reader::ByteReader;
pub use byte_string_parser_stage::ByteStringParserStage;
pub(super) use contiguous_bytes::contiguous_bytes;
pub use file_sink_stage::FileSinkStage;
pub use file_source_stage::FileSourceStage;
pub use illegal_argument_error::IllegalArgumentError;
pub use illegal_state_error::IllegalStateError;
pub use input_stream_source_stage::InputStreamSourceStage;
pub use io_operation_incomplete_error::IoOperationIncompleteError;
pub use io_result::IoResult;
pub use io_result_future::IoResultFuture;
pub use need_more_data::NeedMoreData;
pub use next_parse_step::NextParseStep;
pub use output_stream_sink_stage::OutputStreamSinkStage;
pub use parse_error::ParseError;
pub use parse_result::ParseResult;
pub use parse_step::ParseStep;
use port_call::{close_port, port_call};
pub use truncation::Truncation;
