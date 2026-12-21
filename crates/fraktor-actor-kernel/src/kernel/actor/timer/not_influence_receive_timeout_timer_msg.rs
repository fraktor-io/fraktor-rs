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

//! Internal timer envelope that does not reset the actor's receive timeout.

use super::TimerMsgHeader;
use crate::kernel::actor::receive_timeout::NotInfluenceReceiveTimeout;

/// Internal timer message wrapper for user messages that do not influence
/// receive timeout.
///
/// Mirrors `TimerSchedulerImpl.NotInfluenceReceiveTimeoutTimerMsg`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct NotInfluenceReceiveTimeoutTimerMsg(pub(crate) TimerMsgHeader);

impl NotInfluenceReceiveTimeout for NotInfluenceReceiveTimeoutTimerMsg {}
