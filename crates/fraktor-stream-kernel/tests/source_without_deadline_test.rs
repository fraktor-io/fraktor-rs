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

//! The stream bridge on a host without a linked deadline service.

mod support {
  pub(crate) mod bridge_abort;
}

use std::time::Duration;

use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload};
use fraktor_stream_kernel::kernel::materializer::StreamMaterializer;

struct BareHost;

impl ExecutionHost for BareHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    std::panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    1
  }
}

define_execution_host!(BareHost);

#[test]
fn missing_deadline_aborts_and_releases_upstream_once() {
  let err = support::bridge_abort::cancellation_failure(&StreamMaterializer::defaults(), Duration::from_secs(1));
  assert_eq!(err.to_string(), "AfterDelay requires a host deadline timer");
}
