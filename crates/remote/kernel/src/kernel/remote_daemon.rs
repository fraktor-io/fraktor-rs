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

//! The remote daemon, which creates and stops the actors that other nodes deploy here
//! (`RemoteDaemon.scala:73-283`).
//!
//! As in Pekko, it is a reference without a mailbox: a message is handled on the thread that sends it.
//! What it decides without looking at an actor is in `fraktor_remote_kernel_domain::remote_daemon`, and
//! what only the provider can do is behind [`RemoteDaemonHost`].

mod child_record;
mod daemon_core;
mod daemon_effect;
mod daemon_error;
mod daemon_table;
mod effect_turn;
mod open_creation;
mod remote_daemon_host;
mod remote_system_daemon;
mod selection_target;
mod supervisor_record;

pub use remote_daemon_host::RemoteDaemonHost;
pub use remote_system_daemon::RemoteSystemDaemon;
