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

//! Classic aggregation following Pekko v2.0.0 Aggregator.scala:29-61 and AggregatorSpec.scala:86-123.

mod aggregated_quotes;
mod aggregator;
mod quote;
mod request_quote;

pub use aggregated_quotes::AggregatedQuotes;
pub use aggregator::Aggregator;
pub use quote::Quote;
pub use request_quote::RequestQuote;
