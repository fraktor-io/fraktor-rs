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

//! Collect replies from multiple actors with a generic `aggregator` behavior using
//! `ActorContext::set_receive_timeout` and `ActorContext::message_adapter`.
//! Demonstrates both complete aggregation when all expected replies arrive and
//! partial aggregation when a slow collaborator triggers the receive timeout.
//! A hotel customer then uses the aggregator with two hotels that speak different protocols.
//!
//! Pekko v2.0.0 sources are
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/Aggregator.scala`
//! (`#behavior`) and
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/AggregatorSpec.scala` (`#usage`).
//!
//! Run with `cargo run -p fraktor-examples --example typed_aggregator`.

use std::{
  io::{self, Write},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::logging::LoggerSpec;
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_examples::{
  run_example,
  typed_aggregator::{
    aggregate_quotes, aggregator, hotel, hotel_customer, price_hotel, silent_hotel, AggregatedQuotes, Quote,
    RequestQuote,
  },
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

fn format_quotes(aggregated: &AggregatedQuotes) -> String {
  aggregated.quotes.iter().map(|quote| format!("{}={}", quote.hotel, quote.price)).collect::<Vec<_>>().join(", ")
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-aggregator", setup);
  let hotel1 = kit.spawn_named(hotel("Hotel1", 120), "hotel-1");
  let hotel2 = kit.spawn_named(hotel("Hotel2", 95), "hotel-2");
  let silent = kit.spawn_named(silent_hotel(), "silent-hotel");
  let results = kit.create_test_probe::<AggregatedQuotes>();
  let settings = kit.test_kit_settings();
  let reply_wait = Duration::from_secs(3);

  let normal_timeout = settings.dilated(Duration::from_secs(3));
  let h1 = hotel1;
  let h2 = hotel2;
  let _complete = kit.spawn(aggregator(
    move |reply_to| {
      h1.tell(RequestQuote { reply_to: reply_to.clone() });
      h2.tell(RequestQuote { reply_to });
    },
    2,
    results.actor_ref().clone(),
    aggregate_quotes,
    normal_timeout,
  ));
  let complete = results.receive_message_within(reply_wait);
  writeln!(out, "all replies: {}", format_quotes(&complete))?;

  let partial_timeout = settings.dilated(Duration::from_millis(200));
  let known_quote = Quote { hotel: "Hotel1".to_owned(), price: 120 };
  let silent_partial = silent;
  let _partial = kit.spawn(aggregator(
    move |reply_to| {
      // Told during setup, so the quote is queued before the receive timeout is armed.
      reply_to.tell(known_quote.clone());
      silent_partial.tell(RequestQuote { reply_to });
    },
    2,
    results.actor_ref().clone(),
    aggregate_quotes,
    partial_timeout,
  ));
  let partial = results.receive_message_within(reply_wait);
  writeln!(out, "after timeout: {}", format_quotes(&partial))?;

  kit.shutdown_test_kit();
  run_hotel_customer(out)
}

fn run_hotel_customer(out: &mut dyn Write) -> io::Result<()> {
  // Keep log events on the event stream and turn off timestamped console logs.
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
    .and(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let mut kit = ActorTestKit::with_setup("typed-aggregator-hotel-customer", setup);
  let quote_hotel = kit.spawn_named(hotel("Quote Hotel", 120), "quote-hotel");
  let price_hotel = kit.spawn_named(price_hotel("Price Hotel", 95), "price-hotel");
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));
  let expected = "Best quote: Price Hotel at 95";

  LoggingTestKit::info(expected)
    .expect(kit.system(), || kit.spawn_named(hotel_customer(quote_hotel, price_hotel, timeout), "customer"));
  kit.shutdown_test_kit();
  writeln!(out, "hotel customer: {expected}")
}

fn main() -> io::Result<()> {
  run_example(run)
}
