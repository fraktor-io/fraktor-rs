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

//! What a message, a run and the life of an actor cost on the real path (#101).
//!
//! Not a port of a Pekko case and not counted in the ledger. Run it with
//! `--nocapture` for the counts, which take no time and do not depend on the load
//! of the machine. The binary has a global allocator of its own.

mod harness;
mod in_place_state_test;
mod lifecycle_test;
mod message_test;
mod repeating_task_test;
mod routing_test;
mod stateful_behavior_test;
mod typed_message_test;
