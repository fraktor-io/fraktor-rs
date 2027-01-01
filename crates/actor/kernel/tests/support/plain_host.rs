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

//! The execution host of a test that needs one only because the collections of the kernel drop their
//! values behind a catcher.

use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload};

/// A host that catches nothing and names no context.
struct PlainHost;

impl ExecutionHost for PlainHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, _payload: PanicPayload) -> ! {
    panic!("a host that catches nothing has nothing to raise again")
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    panic!("these tests draw no number")
  }
}

define_execution_host!(PlainHost);
