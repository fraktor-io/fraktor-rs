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

//! Consolidated integration test harness for `fraktor-stream`.

extern crate fraktor_actor;

#[macro_use]
mod support {
  mod await_result;
  #[macro_use]
  mod coder_spec_cases;
  mod decoder_flow;
  mod head_sink;
  mod running_streams;
  mod sink_of;
  mod source_of;
  mod supervised_materializer;
  mod test_time;

  pub(super) use await_result::await_result;
  pub(super) use decoder_flow::DecoderFlow;
  pub(super) use head_sink::head_sink;
  pub(super) use running_streams::running_streams;
  pub(super) use sink_of::SinkOf;
  pub(super) use source_of::SourceOf;
  pub(super) use supervised_materializer::{idle_logic, idle_stage, started_system, started_system_with_dispatchers};
  pub(super) use test_time::TestTime;
}

mod actor_materializer_spec;
mod broadcast_hub_sink_spec;
mod byte_string_parser_spec;
mod compression_spec;
mod deflate_spec;
mod file_sink_spec;
mod file_source_spec;
mod flow_flat_map_prefix_spec;
mod flow_section_spec;
mod framing_spec;
mod graph_mat_value_spec;
mod gzip_spec;
mod input_stream_public_mbt_test;
mod input_stream_read_timeout_test;
mod input_stream_sink_spec;
mod input_stream_source_spec;
mod json_framing_spec;
mod linear_traversal_builder_spec;
#[cfg(feature = "config")]
mod materializer_settings_config_test;
mod materializer_state_spec;
mod materializer_with_attributes_spec;
mod output_stream_sink_spec;
mod output_stream_source_spec;
mod raw_input_pbt_test;
mod stream_converters_output_stream_test;
mod stream_io_review_regression_test;
mod stream_materializer_migration_test;
mod traversal_builder_spec;
mod zstd_spec;
