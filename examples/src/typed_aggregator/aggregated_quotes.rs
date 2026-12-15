// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Aggregated quote result returned once all replies arrive or the receive timeout fires.

use super::Quote;

/// Quotes collected by the aggregator, sorted by ascending price and hotel name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggregatedQuotes {
  /// Collected quotes in deterministic sorted order.
  pub quotes: Vec<Quote>,
}
