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

//! What the actors of one balancing dispatcher share.
//!
//! Mirrors `org.apache.pekko.dispatch.BalancingDispatcher`.

mod balancing_team;
mod sender_admissions;

pub(crate) use balancing_team::BalancingTeam;
pub(crate) use sender_admissions::SenderAdmissions;
