// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What `MessageDispatcher` does with inbound messages on a running system, and the replay of
//! `specs/interface/untrusted_message_dispatch_contract.qnt`.

extern crate fraktor_remote_testkit;

mod support {
  mod quint_replay;
  #[expect(dead_code, reason = "the tests here drive their system themselves")]
  mod test_host;
  mod test_time;

  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
  pub(super) use test_host::{TestBoundary, TestSignals};
  pub(super) use test_time::TestTime;
}

mod remote_actor_ref_provider {
  #[expect(dead_code, reason = "the life cycle of the provider has tests of its own")]
  mod provider_host;
  #[expect(dead_code, reason = "the life cycle of the provider has tests of its own")]
  mod test_transport;

  pub(super) use provider_host::ProviderHost;
  use test_transport::TestTransport;
}

mod untrusted_message_dispatch {
  mod dispatch_host;
  mod entries;
  mod replay;

  use dispatch_host::{envelope, selection, DispatchHost, Settings, CHILD, INNER, RECEPTIONIST};
}
