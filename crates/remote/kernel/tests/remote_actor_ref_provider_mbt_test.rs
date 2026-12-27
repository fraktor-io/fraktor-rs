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

//! Replays `specs/interface/remote_actor_ref_provider_contract.qnt` on actor systems with the remote provider.

extern crate fraktor_remote_testkit;

mod support {
  mod test_host;
  mod test_time;

  pub(super) use test_host::{TestBoundary, TestSignals};
  pub(super) use test_time::TestTime;
}

mod remote_actor_ref_provider {
  mod provider_host;
  mod replay;
  mod test_transport;

  use provider_host::{ProviderHost, HOST, PORT};
  use test_transport::TestTransport;
}
