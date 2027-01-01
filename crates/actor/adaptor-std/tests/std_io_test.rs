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

//! The transports of `io` on the loopback of the host.

mod std_io {
  mod bench;
  mod event_log;
  mod opened;
  mod selector_mbt_test;
  mod selector_scene;
  mod tcp_transport_test;
  mod udp_transport_test;

  use bench::{read, Bench, ANY, SELECTOR};
  use event_log::EventLog;
  use opened::Opened;
  use selector_scene::{RealSelector, Server, Watch};
}
mod support {
  mod replay_trail;

  pub(super) use replay_trail::{Compared, Differences, Fields, Trail};
}
mod test_support;
