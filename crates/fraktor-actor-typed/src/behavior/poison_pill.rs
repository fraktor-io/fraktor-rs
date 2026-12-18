// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The signal poison pill for typed actors and the interceptor that stops on it.
//!
//! Mirrors the types of `org/apache/pekko/actor/typed/internal/PoisonPill.scala`.

mod interceptor;
mod poison_pill_value;

pub use interceptor::PoisonPillInterceptor;
pub use poison_pill_value::PoisonPill;
