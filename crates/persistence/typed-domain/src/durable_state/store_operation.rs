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

//! What an effect asks the durable state store for.

/// The store call of an effect. Its side effects run once the store has confirmed it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreOperation<S> {
  /// No call. The side effects run at once.
  Nothing,
  /// Store the state at the next revision.
  Upsert(S),
  /// Delete the state at the next revision.
  Delete,
}
