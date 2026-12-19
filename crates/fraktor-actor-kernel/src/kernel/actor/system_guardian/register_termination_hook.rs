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

//! The message that registers an interest in the end of the system guardian.

/// Mirrors `org.apache.pekko.actor.SystemGuardian.RegisterTerminationHook`: an
/// actor that sends it to `/system` names itself as a hook to be told that the
/// system guardian is about to stop, ahead of the user guardian's end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RegisterTerminationHook;
