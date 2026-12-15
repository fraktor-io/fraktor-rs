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

//! Hotel search result.

use super::Quote;

/// Quotes available at completion, cheapest first.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AggregatedQuotes {
  /// Empty if no hotel replied before the receive timeout.
  pub quotes: Vec<Quote>,
}

impl AggregatedQuotes {
  pub(super) fn by_price(mut quotes: Vec<Quote>) -> Self {
    quotes.sort_by_key(|quote| quote.price);
    Self { quotes }
  }
}
