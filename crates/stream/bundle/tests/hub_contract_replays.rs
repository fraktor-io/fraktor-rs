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

//! Replays the contracts of the stream hubs against the real hubs, through the public API only.
//!
//! A BroadcastHub, a MergeHub and each of their users are stages on interpreters of their own, as Pekko's
//! materializer would run them.

extern crate fraktor_actor;

mod support {
  mod test_time;

  pub(super) use test_time::TestTime;
}

mod hub_contract {
  mod audience;
  mod broadcast_hub;
  mod island;
  mod merge_hub;
  mod partition_hub;
  mod polled_audience;
  mod replay;
}
