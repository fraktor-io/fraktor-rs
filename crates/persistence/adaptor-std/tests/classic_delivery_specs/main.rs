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

//! Classic persistent actors with at-least-once delivery, in a system with thread pools. Each `*_test`
//! module ports one spec of `persistence/src/test/scala/` of Apache Pekko v2.0.0.

mod at_least_once_delivery_crash_test;
mod at_least_once_delivery_failure_test;
mod at_least_once_delivery_test;
mod delivery_actors;
mod fixture;
