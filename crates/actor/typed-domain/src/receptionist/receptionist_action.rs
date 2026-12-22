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

//! Inputs to the membership rules of a local receptionist.

/// Operation on one actor's membership for one service key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReceptionistAction {
  /// Associate the actor with the key as a service instance.
  Register,
  /// Withdraw the actor as a service instance under this key.
  Deregister {
    /// Whether this actor is registered as a service for at least one key.
    has_registration: bool,
  },
  /// Add the actor as a recipient of listings for this key.
  Subscribe,
  /// Remove the stopped actor's service role from this key, as the
  /// termination message of a service watch does.
  ServiceTerminated,
  /// Remove the stopped actor's subscriber role from this key, as the
  /// termination message of a subscriber watch does.
  SubscriberTerminated,
}
