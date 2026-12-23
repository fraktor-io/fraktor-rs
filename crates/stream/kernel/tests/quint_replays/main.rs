// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays of the stream specs through `quint-connect`.

extern crate fraktor_actor;

mod compare_test;
mod flatten_stage_mbt_test;
#[expect(dead_code, reason = "shared test support modules expose helpers used by sibling specs")]
#[path = "../support/log_probe.rs"]
mod log_probe;
mod map_async_user_panic_mbt_test;
mod mbt_support_test;
mod port_protocol_mbt_test;
mod replay;
mod stage_error_log_mbt_test;
#[path = "../support/test_system.rs"]
mod test_system;
#[path = "../support/test_time.rs"]
mod test_time;
