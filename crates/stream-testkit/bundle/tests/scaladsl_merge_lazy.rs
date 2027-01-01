// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ports of the specs of the operators that merge or flatten sources
//! (`stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/`), and what they share.

mod flow_concat_all_spec;
mod flow_flat_map_concat_parallelism_spec;
mod flow_flatten_merge_spec;
mod flow_interleave_all_spec;
mod flow_merge_all_spec;

use fraktor_stream_kernel::kernel::attributes::Attributes;

use crate::stream_system::StreamSystem;

/// The system of a spec with `initial-input-buffer-size = 2`. The largest size stays 16.
fn stream_system() -> StreamSystem {
  StreamSystem::with_attributes(Attributes::input_buffer(2, 16).expect("a valid input buffer"))
}
