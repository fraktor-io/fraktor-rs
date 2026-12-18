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

//! Command asking a [`BackoffSupervisor`](super::backoff::BackoffSupervisor) for its current child.

/// Send this message to a backoff supervisor to receive a
/// [`CurrentChild`](super::CurrentChild) reply with the current child reference, if any.
///
/// Mirrors `org.apache.pekko.pattern.BackoffSupervisor.GetCurrentChild`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct GetCurrentChild;
