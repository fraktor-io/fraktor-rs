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

//! Management message requesting the current list of routees from a router.

/// Requests the current list of [`Routee`](crate::kernel::routing::Routee)
/// entries from a router head, which replies with
/// [`Routees`](crate::kernel::routing::management::Routees).
///
/// Mirrors `org.apache.pekko.routing.GetRoutees`. Pekko's
/// `abstract class GetRoutees` and `case object GetRoutees` are collapsed into
/// a single unit struct in Rust (subclassing extension points are out of scope).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GetRoutees;
