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

//! Port of `stream-tests/.../SystemMaterializerSpec.scala` (#1888, GAP-SAI-001 #1881).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{attributes::Attributes, dsl::Source};
use fraktor_stream_testkit::testkit::TestSink;

use super::stream_system::StreamSystem;

#[test]
fn default_system_materializer_runs_streams_and_derives_additional_instances() {
  let sys_mat = StreamSystem::start();
  assert!(!sys_mat.is_shutdown());
  let probe = Source::single(42).run_with(&TestSink::probe(), &sys_mat).expect("the stream runs");
  probe.request(1);
  probe.expect_next(42);
  probe.expect_complete();

  let derived = sys_mat.with_attributes(Attributes::name("additional"));
  assert_eq!(derived.default_attributes().name_lifted().as_deref(), Some("additional"));
}
