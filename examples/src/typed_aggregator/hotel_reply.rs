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

//! Reply from either hotel protocol, collected by the hotel customer's aggregator.

use super::{Price, Quote};

/// A reply from a hotel that answers with a [`Quote`] or with a [`Price`].
///
/// Pekko's `HotelCustomer` collects these as `Any`. The enum keeps the two reply types apart, and
/// its `From` impls let the aggregator's reply reference be narrowed to either one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HotelReply {
  /// Reply of a hotel that answers [`RequestQuote`](super::RequestQuote).
  Quote(Quote),
  /// Reply of a hotel that answers [`RequestPrice`](super::RequestPrice).
  Price(Price),
}

impl From<Quote> for HotelReply {
  fn from(quote: Quote) -> Self {
    Self::Quote(quote)
  }
}

impl From<Price> for HotelReply {
  fn from(price: Price) -> Self {
    Self::Price(price)
  }
}
