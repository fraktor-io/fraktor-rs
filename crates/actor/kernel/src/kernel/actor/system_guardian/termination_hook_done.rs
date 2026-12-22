// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The message a termination hook sends back when its work is finished.

/// Mirrors `org.apache.pekko.actor.SystemGuardian.TerminationHookDone`: a hook
/// that received [`TerminationHook`](super::TerminationHook) answers with it
/// once its asynchronous flush is done, and the system guardian stops when every
/// registered hook has answered or has stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TerminationHookDone;
