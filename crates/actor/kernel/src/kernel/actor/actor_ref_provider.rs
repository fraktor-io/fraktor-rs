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

//! What stands around the guardians of a system (`ActorRefProvider.scala`).

mod bubble_walker;
mod guardian;
mod stop_child;
mod system_guardian;

pub(crate) use bubble_walker::BubbleWalker;
pub(crate) use guardian::Guardian;
pub(crate) use stop_child::StopChild;
pub(crate) use system_guardian::SystemGuardian;
