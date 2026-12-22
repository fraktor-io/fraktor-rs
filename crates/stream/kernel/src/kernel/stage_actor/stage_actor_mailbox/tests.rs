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

//! The MBT cases that inspect the lazy dispatch's private mailbox.

#[allow(dead_code, reason = "the actor interop tests use different methods of this probe")]
mod actor_probe;
extern crate fraktor_actor;

mod actor_ref_sink_mbt_test;
mod stage_actor_ref_mbt_test;

use super::StageActorMailbox;
use crate::kernel::tests::{EventRecorder, QueueBoundary, TestTime};
