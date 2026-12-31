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

//! The judgments of DNS lookups: when a cached answer ends, which question comes next, which request ids
//! are free, and where a message on a TCP connection ends.

mod cache_deadline;
mod cache_lifetime;
mod enhanced_double_hash;
pub mod request_ids;
pub mod resolution;
pub mod tcp_frame;

pub use cache_deadline::CacheDeadline;
pub use cache_lifetime::CacheLifetime;
pub use enhanced_double_hash::EnhancedDoubleHash;
