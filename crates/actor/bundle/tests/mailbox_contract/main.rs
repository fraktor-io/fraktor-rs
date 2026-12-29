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

//! Replays the contract of the mailbox against real actor systems, through the public API only.
//!
//! The systems here run their actors on threads of their own. No test drives them: the replays wait
//! on channels of the standard library, and a receive on such a channel does not know the system.

mod activity;
mod balancing_pool_mailbox;
mod balancing_team;
mod caller_driven_system;
mod cast;
mod dead_letter_order;
mod message_sender;
mod one_actor;
mod replay;
mod separate_mailboxes;
mod shared_thread;
mod split_send;
mod throughput_deadline;
