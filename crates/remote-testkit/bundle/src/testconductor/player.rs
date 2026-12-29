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

//! The client side of a multi-node test (`Player.scala`).

mod client_data;
mod client_fsm;
mod client_state;
mod connected;
mod connection_failure;
mod player_handler;
mod waiter;

use client_data::ClientData;
use client_state::ClientState;
use connection_failure::ConnectionFailure;
use player_handler::PlayerHandler;

pub(super) use client_fsm::ClientFsm;
pub(super) use connected::Connected;
pub(super) use waiter::Waiter;
