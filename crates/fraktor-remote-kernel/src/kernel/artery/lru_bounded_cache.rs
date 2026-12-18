// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Fixed-capacity LRU cache, its policy hooks, statistics, and construction errors (`LruBoundedCache.scala`).

mod error;
mod lru_bounded_cache_value;
mod policy;
mod statistics;

pub use error::LruBoundedCacheError;
pub use lru_bounded_cache_value::LruBoundedCache;
pub use policy::LruCachePolicy;
pub use statistics::CacheStatistics;
