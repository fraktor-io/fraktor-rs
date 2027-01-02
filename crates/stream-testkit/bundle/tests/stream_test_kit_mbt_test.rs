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

//! Quint replays of `StreamTestKit::assert_all_stages_stopped` (#3886), `LinearStreamProbe::shutdown` (#4219),
//! `AsyncTimeProbe` (#1267), and the single steps of `GraphInterpreterSpecKit` (#1267).

extern crate fraktor_actor;

#[expect(dead_code, reason = "the module is shared with `integration`, which uses the rest of it")]
mod stream_system;

mod async_time {
  mod probe;
  mod replay;
  mod walk;
}

mod stream_test_kit {
  mod graph_kit;
  mod linear_stream_probe_shutdown_mbt_test;
  mod mbt_support_test;
  mod replay;
}

mod test_publisher_probe {
  mod mbt_support_test;

  pub(crate) use mbt_support_test::{run_mbt, QuintRun};
}

use test_publisher_probe as mbt_support_test;
