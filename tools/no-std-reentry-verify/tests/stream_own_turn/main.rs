// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! #3966: how the actor of a stream island recognizes its own turn, on a host that names its contexts, on one where
//! only the boundary does, and on one where nothing does. The kernel of the actors is built without `std` here.

#![cfg(not(feature = "std"))]

mod hosted_island;
mod own_turn_mbt;
mod own_turn_test;
