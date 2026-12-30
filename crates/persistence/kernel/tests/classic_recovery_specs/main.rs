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

//! Recovery, stashing and timers of classic persistent actors, ported from the specs of
//! `persistence/src/test/scala/org/apache/pekko/persistence/`.

mod bounded_stashing_test;
mod fixture;
mod many_recoveries_test;
mod optimized_recovery_test;
mod recovery_timeout_test;
mod stashing_test;
mod stepping_journal;
mod timer_test;
