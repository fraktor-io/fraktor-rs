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

//! The [`RemotingTerminator`](fraktor_remote_kernel::kernel::shutdown::RemotingTerminator) of a real
//! actor system (`RemoteActorRefProvider.scala:67-108`). No Pekko test covers it.

extern crate fraktor_remote_testkit;

mod support {
  mod test_host;
  mod test_node;
  mod test_time;

  pub(super) use test_node::TestNode;
  pub(super) use test_time::TestTime;
}

mod remoting_terminator {
  mod logging;
  mod replay;
  mod terminator_host;
  mod test_transport;

  use terminator_host::{TerminatorHost, View};
  use test_transport::{ShutdownRefused, TestTransport};
}
