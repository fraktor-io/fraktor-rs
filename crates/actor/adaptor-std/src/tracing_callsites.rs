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

//! The `tracing` callsites that the logger makes while it runs.
//!
//! A `tracing` event needs metadata that lives for the whole program: its
//! target and the names of its fields are `&'static str`. The macros make that
//! metadata at compile time, but the logger learns the logger name and the
//! names of the diagnostic context only from each event. This module makes the
//! metadata the first time a level, target and field names come together,
//! leaks it, registers its callsite with `tracing`, and hands the same callsite
//! out for every later event of that shape.

mod runtime_callsite;

pub use runtime_callsite::{callsite, fallback, RuntimeCallsite, FALLBACK_FIELDS};
