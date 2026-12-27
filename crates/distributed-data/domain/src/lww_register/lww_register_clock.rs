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

/// Gives the writes of a register their timestamps (`LWWRegister.scala:23-31`).
pub trait LwwRegisterClock<A> {
  /// The timestamp of the write that sets `value`, where `current` is the timestamp of the register.
  fn next_timestamp(&self, current: i64, value: &A) -> i64;
}
