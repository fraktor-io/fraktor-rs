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

//! The answer to a TCP command that failed.

use fraktor_actor_kernel::kernel::io::tcp::protocol::{CommandFailed, TcpEvent};
use fraktor_testkit::test_kit::TestProbe;

use super::wait;

/// The answer to a command that failed.
pub fn expect_failure(probe: &mut TestProbe) -> CommandFailed {
  match probe.expect_msg_type_within::<TcpEvent>(wait()) {
    | TcpEvent::CommandFailed(failed) => failed,
    | other => panic!("{other:?} is no failure"),
  }
}
