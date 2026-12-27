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

//! The [`RemoteSystemDaemon`](fraktor_remote_kernel::kernel::remote_daemon::RemoteSystemDaemon) of a real
//! actor system (`RemoteDaemon.scala:73-283`): the replay of its contract, and what the contract leaves out.

extern crate fraktor_remote_testkit;

mod support {
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod test_host;
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod test_node;
  mod test_time;

  pub(super) use test_host::TestSignals;
  pub(super) use test_node::TestNode;
  pub(super) use test_time::TestTime;
}

mod remote_system_daemon {
  mod daemon_host;
  mod held_dispatcher;
  mod mbt_support_test;
  mod messages;
  mod open_creation;
  mod replay;
  mod shutdown;
  mod test_provider;
  mod view;

  use daemon_host::DaemonHost;
  use held_dispatcher::HeldDispatcher;
  use open_creation::OpenCreation;
  use test_provider::TestProvider;
  use view::{Ending, Outcome, Request, Supervisor, Trust, View};
}
