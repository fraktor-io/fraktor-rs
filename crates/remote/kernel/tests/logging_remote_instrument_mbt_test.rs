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

//! What Pekko's `LoggingRemoteInstrument` logs of the messages that an outbound connection sends, and the
//! replay of `specs/interface/logging_remote_instrument_contract.qnt`.

extern crate fraktor_remote_testkit;

mod support {
  mod quint_replay;
  mod serializing_system;

  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
  pub(super) use serializing_system::{start_system, start_system_with};
}

mod logging_remote_instrument {
  mod entries;
  mod installation;
  mod logged_connection;
  mod replay;

  use logged_connection::{logged, settings, LoggedConnection, Number, Text};
}
