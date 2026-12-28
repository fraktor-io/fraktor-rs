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

//! Integration tests for the typed Aggregator interaction pattern example.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_examples::typed_aggregator::{
  aggregate_quotes, aggregator, hotel, hotel_customer, price_hotel, silent_hotel, AggregatedQuotes, Quote,
  RequestPrice, RequestQuote,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

fn quiet_kit(name: &str) -> ActorTestKit {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorTestKit::with_setup(name, setup)
}

#[test]
fn aggregator_collects_all_expected_replies_and_stops() {
  let mut kit = quiet_kit("AggregatorAllReplies");
  let hotel1 = kit.create_test_probe::<RequestQuote>();
  let hotel2 = kit.create_test_probe::<RequestQuote>();
  let reply_probe = kit.create_test_probe::<AggregatedQuotes>();
  let settings = kit.test_kit_settings();
  let reply_wait = Duration::from_secs(3);
  let no_message_window = settings.dilated(Duration::from_millis(50));
  let receive_timeout = settings.dilated(Duration::from_secs(3));

  let h1 = hotel1.actor_ref().clone();
  let h2 = hotel2.actor_ref().clone();
  let agg = kit.spawn(aggregator(
    move |reply_to| {
      h1.tell(RequestQuote { reply_to: reply_to.clone() });
      h2.tell(RequestQuote { reply_to });
    },
    2,
    reply_probe.actor_ref().clone(),
    aggregate_quotes,
    receive_timeout,
  ));

  let req1 = hotel1.receive_message_within(reply_wait);
  let req2 = hotel2.receive_message_within(reply_wait);

  req1.reply_to.tell(Quote { hotel: "Hotel1".to_owned(), price: 120 });
  reply_probe.expect_no_message_within(no_message_window);

  req2.reply_to.tell(Quote { hotel: "Hotel2".to_owned(), price: 95 });
  reply_probe.expect_message_within(
    reply_wait,
    AggregatedQuotes {
      quotes: vec![Quote { hotel: "Hotel2".to_owned(), price: 95 }, Quote { hotel: "Hotel1".to_owned(), price: 120 }],
    },
  );
  reply_probe.expect_terminated(&agg);

  kit.shutdown_test_kit();
}

#[test]
fn aggregator_returns_partial_replies_when_receive_timeout_fires() {
  let mut kit = quiet_kit("AggregatorPartialTimeout");
  let hotel2 = kit.create_test_probe::<RequestQuote>();
  let reply_probe = kit.create_test_probe::<AggregatedQuotes>();
  let settings = kit.test_kit_settings();
  let reply_wait = Duration::from_secs(3);
  let receive_timeout = settings.dilated(Duration::from_millis(150));

  let h2 = hotel2.actor_ref().clone();
  let agg = kit.spawn(aggregator(
    move |reply_to| {
      reply_to.tell(Quote { hotel: "Hotel1".to_owned(), price: 120 });
      h2.tell(RequestQuote { reply_to });
    },
    2,
    reply_probe.actor_ref().clone(),
    aggregate_quotes,
    receive_timeout,
  ));

  let _req2 = hotel2.receive_message_within(reply_wait);

  reply_probe.expect_message_within(
    reply_wait,
    AggregatedQuotes { quotes: vec![Quote { hotel: "Hotel1".to_owned(), price: 120 }] },
  );
  reply_probe.expect_terminated(&agg);

  kit.shutdown_test_kit();
}

#[test]
fn aggregator_returns_empty_result_when_no_replies_arrive_before_receive_timeout() {
  let mut kit = quiet_kit("AggregatorEmptyTimeout");
  let hotel1 = kit.create_test_probe::<RequestQuote>();
  let hotel2 = kit.create_test_probe::<RequestQuote>();
  let reply_probe = kit.create_test_probe::<AggregatedQuotes>();
  let settings = kit.test_kit_settings();
  let reply_wait = Duration::from_secs(3);
  let receive_timeout = settings.dilated(Duration::from_millis(150));

  let h1 = hotel1.actor_ref().clone();
  let h2 = hotel2.actor_ref().clone();
  let agg = kit.spawn(aggregator(
    move |reply_to| {
      h1.tell(RequestQuote { reply_to: reply_to.clone() });
      h2.tell(RequestQuote { reply_to });
    },
    2,
    reply_probe.actor_ref().clone(),
    aggregate_quotes,
    receive_timeout,
  ));

  let _req1 = hotel1.receive_message_within(reply_wait);
  let _req2 = hotel2.receive_message_within(reply_wait);

  reply_probe.expect_message_within(reply_wait, AggregatedQuotes { quotes: Vec::new() });
  reply_probe.expect_terminated(&agg);

  kit.shutdown_test_kit();
}

#[test]
fn aggregator_with_hotel_and_silent_hotel_actors_matches_example_flow() {
  let mut kit = quiet_kit("AggregatorExampleActors");
  let hotel1 = kit.spawn_named(hotel("Hotel1", 120), "hotel-1");
  let hotel2 = kit.spawn_named(hotel("Hotel2", 95), "hotel-2");
  let silent = kit.spawn_named(silent_hotel(), "silent-hotel");
  let reply_probe = kit.create_test_probe::<AggregatedQuotes>();
  let settings = kit.test_kit_settings();
  let reply_wait = Duration::from_secs(3);

  let complete = kit.spawn(aggregator(
    move |reply_to| {
      hotel1.tell(RequestQuote { reply_to: reply_to.clone() });
      hotel2.tell(RequestQuote { reply_to });
    },
    2,
    reply_probe.actor_ref().clone(),
    aggregate_quotes,
    settings.dilated(Duration::from_secs(10)),
  ));
  reply_probe.expect_message_within(
    reply_wait,
    AggregatedQuotes {
      quotes: vec![Quote { hotel: "Hotel2".to_owned(), price: 95 }, Quote { hotel: "Hotel1".to_owned(), price: 120 }],
    },
  );
  reply_probe.expect_terminated(&complete);

  let partial = kit.spawn(aggregator(
    move |reply_to| {
      reply_to.tell(Quote { hotel: "Hotel1".to_owned(), price: 120 });
      silent.tell(RequestQuote { reply_to });
    },
    2,
    reply_probe.actor_ref().clone(),
    aggregate_quotes,
    settings.dilated(Duration::from_millis(150)),
  ));
  reply_probe.expect_message_within(
    reply_wait,
    AggregatedQuotes { quotes: vec![Quote { hotel: "Hotel1".to_owned(), price: 120 }] },
  );
  reply_probe.expect_terminated(&partial);

  kit.shutdown_test_kit();
}

#[test]
fn aggregator_with_zero_expected_replies_sends_replies_received_before_receive_timeout() {
  let mut kit = quiet_kit("AggregatorZeroExpectedWithReplies");
  let reply_probe = kit.create_test_probe::<AggregatedQuotes>();
  let settings = kit.test_kit_settings();
  let receive_timeout = settings.dilated(Duration::from_secs(1));
  let reply_wait = Duration::from_secs(5);

  let agg = kit.spawn(aggregator(
    |reply_to| {
      reply_to.tell(Quote { hotel: "Hotel1".to_owned(), price: 120 });
      reply_to.tell(Quote { hotel: "Hotel2".to_owned(), price: 95 });
    },
    0,
    reply_probe.actor_ref().clone(),
    aggregate_quotes,
    receive_timeout,
  ));

  reply_probe.expect_message_within(
    reply_wait,
    AggregatedQuotes {
      quotes: vec![Quote { hotel: "Hotel2".to_owned(), price: 95 }, Quote { hotel: "Hotel1".to_owned(), price: 120 }],
    },
  );
  reply_probe.expect_terminated(&agg);

  kit.shutdown_test_kit();
}

#[test]
fn aggregator_with_zero_expected_replies_and_no_replies_waits_for_receive_timeout() {
  let mut kit = quiet_kit("AggregatorZeroExpectedNoReplies");
  let reply_probe = kit.create_test_probe::<AggregatedQuotes>();
  let settings = kit.test_kit_settings();
  let receive_timeout = settings.dilated(Duration::from_secs(3));
  let no_message_window = settings.dilated(Duration::from_millis(300));
  let reply_wait = Duration::from_secs(10);

  let agg =
    kit.spawn(aggregator(|_reply_to| {}, 0, reply_probe.actor_ref().clone(), aggregate_quotes, receive_timeout));

  reply_probe.expect_no_message_within(no_message_window);
  reply_probe.expect_message_within(reply_wait, AggregatedQuotes { quotes: Vec::new() });
  reply_probe.expect_terminated(&agg);

  kit.shutdown_test_kit();
}

fn expect_best_quote(quote_price: u32, price_price: u32, expected: &str) {
  let mut kit = ActorTestKit::new("typed-aggregator-hotel-customer");
  let quote_hotel = kit.spawn_named(hotel("Quote Hotel", quote_price), "quote-hotel");
  let price_hotel = kit.spawn_named(price_hotel("Price Hotel", price_price), "price-hotel");
  let timeout = kit.test_kit_settings().dilated(Duration::from_secs(3));

  LoggingTestKit::info(expected)
    .expect(kit.system(), || kit.spawn_named(hotel_customer(quote_hotel, price_hotel, timeout), "customer"));

  kit.shutdown_test_kit();
}

#[test]
fn hotel_customer_picks_the_cheapest_offer_across_both_hotel_protocols() {
  expect_best_quote(120, 95, "Best quote: Price Hotel at 95");
  expect_best_quote(80, 95, "Best quote: Quote Hotel at 80");
}

#[test]
fn hotel_customer_uses_the_replies_that_arrive_before_the_timeout() {
  let mut kit = ActorTestKit::new("typed-aggregator-hotel-customer-partial");
  let quote_hotel = kit.spawn_named(hotel("Quote Hotel", 120), "quote-hotel");
  let silent_price_hotel = kit.spawn_named(Behaviors::ignore::<RequestPrice>(), "silent-price-hotel");
  let timeout = kit.test_kit_settings().dilated(Duration::from_millis(200));

  LoggingTestKit::info("Best quote: Quote Hotel at 120")
    .expect(kit.system(), || kit.spawn_named(hotel_customer(quote_hotel, silent_price_hotel, timeout), "customer"));

  kit.shutdown_test_kit();
}

#[test]
fn hotel_customer_reports_no_offer_when_no_hotel_answers() {
  let mut kit = ActorTestKit::new("typed-aggregator-hotel-customer-empty");
  let silent_quote_hotel = kit.spawn_named(silent_hotel(), "silent-quote-hotel");
  let silent_price_hotel = kit.spawn_named(Behaviors::ignore::<RequestPrice>(), "silent-price-hotel");
  let timeout = kit.test_kit_settings().dilated(Duration::from_millis(200));

  LoggingTestKit::info("Best quote: N/A").expect(kit.system(), || {
    kit.spawn_named(hotel_customer(silent_quote_hotel, silent_price_hotel, timeout), "customer")
  });

  kit.shutdown_test_kit();
}
