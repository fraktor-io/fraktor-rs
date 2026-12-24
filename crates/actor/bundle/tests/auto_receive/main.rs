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

//! What a cell does with one message, and in which order (#2413).
//!
//! `ActorCell.invoke` cancels the receive timeout, hands an
//! `AutoReceivedMessage` to `autoReceiveMessage` and any other message to
//! `receive`, tells the parent of a failure, and schedules the timeout again
//! (`ActorCell.scala:568-601`). The envelope of a timer is opened on the way
//! (`Timers.scala:51-66`), and the message of a `watch_with` takes the place of
//! the `Terminated` (`dungeon/DeathWatch.scala:82-94`).

mod auto_receive_mbt_test;
mod auto_receive_test;
mod fsm_timer_test;
mod scene;
