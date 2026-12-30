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

//! Checks the actors and flows of the `stream_typed_actor_flow_ask` example.

use std::{collections::BTreeMap, time::Duration};

use fraktor_actor_kernel::kernel::pattern::ErrorMessage;
use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_examples::{
  stream_collecting_subscriber::CollectingSubscriber,
  stream_typed_actor_flow_ask::{
    price_desk, quote_flow, quote_order_flow, reserve_flow, reserve_order_flow, stock_keeper, Price, Quote,
  },
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes, dsl::Source, error::WatchedActorTerminatedError, io::IllegalArgumentError,
  supervision::SupervisionDecider,
};

use crate::typed_stream_kit::{dilated, drain, failure_of, settle, texts, with_streams, LIMIT};

fn stock() -> BTreeMap<String, u32> {
  BTreeMap::from([("ink".to_owned(), 1), ("pen".to_owned(), 2)])
}

fn numbered(names: &[&str]) -> Vec<(String, u32)> {
  texts(names).into_iter().zip(1..).collect()
}

#[test]
fn prices_keep_the_order_of_the_items_when_the_desk_answers_in_reverse() {
  for (parallelism, batch) in [(1, 1), (2, 2), (5, 5), (8, 4)] {
    with_streams("AskOrder", |kit, materializer| {
      let output = kit.create_test_probe::<String>();
      let desk = kit.spawn(price_desk(batch, output.actor_ref().clone()));
      let quotes = quote_flow(parallelism, &desk, dilated(kit, LIMIT)).expect("the flow is built");
      let items: Vec<String> = (1..=40).map(|number| format!("item-{number}")).collect();
      let prices = CollectingSubscriber::new();
      let source = Source::from_vec(items.clone()).via(quotes);
      source.run_with(&prices.sink(), materializer.stream_materializer()).expect("the stream runs");

      drain(materializer, &prices);

      let expected: Vec<_> = items.into_iter().map(|item| Price { cents: item.len() * 25, item }).collect();
      assert_eq!(prices.items(), expected, "parallelism {parallelism}, batch {batch}");
      assert!(matches!(prices.end(), Some(Ok(()))));
    });
  }
}

#[test]
fn no_more_questions_than_the_parallelism_are_in_flight() {
  with_streams("AskParallelism", |kit, materializer| {
    let output = kit.create_test_probe::<String>();
    let desk = kit.spawn(price_desk(3, output.actor_ref().clone()));
    let quotes = quote_flow(2, &desk, dilated(kit, LIMIT)).expect("the flow is built");
    let prices = CollectingSubscriber::new();
    let source = Source::from_vec(texts(&["a", "b", "c"])).via(quotes);
    source.run_with(&prices.sink(), materializer.stream_materializer()).expect("the stream runs");

    drain(materializer, &prices);

    assert_eq!(output.receive_messages_within(2, LIMIT), texts(&["desk is asked about a", "desk is asked about b"]));
    output.expect_no_message();
    assert!(prices.items().is_empty());
    assert!(prices.end().is_none());
  });
}

#[test]
fn order_numbers_stay_with_their_items() {
  with_streams("AskContext", |kit, materializer| {
    let output = kit.create_test_probe::<String>();
    let desk = kit.spawn(price_desk(3, output.actor_ref().clone()));
    let quotes = quote_order_flow(3, &desk, dilated(kit, LIMIT)).expect("the flow is built");
    let prices = CollectingSubscriber::new();
    let source = Source::from_vec(numbered(&["ink", "pen", "ink"])).via(quotes);
    source.run_with(&prices.sink(), materializer.stream_materializer()).expect("the stream runs");

    drain(materializer, &prices);

    let orders: Vec<_> = prices.items().into_iter().map(|(price, order)| (price.item, order)).collect();
    assert_eq!(orders, numbered(&["ink", "pen", "ink"]));
  });
}

#[test]
fn a_refusal_fails_the_stream_with_the_error_of_the_status_reply() {
  with_streams("AskStatus", |kit, materializer| {
    let keeper = kit.spawn(stock_keeper(stock()));
    let reservations = reserve_flow(1, &keeper, dilated(kit, LIMIT)).expect("the flow is built");
    let confirmations = CollectingSubscriber::new();
    let source = Source::from_vec(texts(&["ink", "ink", "pen"])).via(reservations);
    source.run_with(&confirmations.sink(), materializer.stream_materializer()).expect("the stream runs");

    drain(materializer, &confirmations);

    assert_eq!(confirmations.items(), texts(&["ink reserved, 0 left"]));
    let error = failure_of(&confirmations);
    assert!(error.downcast_ref::<ErrorMessage>().is_some(), "{error:?}");
    assert_eq!(error.to_string(), "ink is sold out");
  });
}

#[test]
fn a_resuming_strategy_drops_only_the_refused_orders() {
  with_streams("AskStatusResume", |kit, materializer| {
    let keeper = kit.spawn(stock_keeper(stock()));
    let reservations = reserve_order_flow(3, &keeper, dilated(kit, LIMIT))
      .expect("the flow is built")
      .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
    let confirmations = CollectingSubscriber::new();
    let source = Source::from_vec(numbered(&["pen", "ink", "ink", "ruler", "pen"])).via(reservations);
    source.run_with(&confirmations.sink(), materializer.stream_materializer()).expect("the stream runs");

    drain(materializer, &confirmations);

    let orders: Vec<_> = confirmations.items().into_iter().map(|(_, order)| order).collect();
    assert_eq!(orders, [1, 2, 5]);
    assert!(matches!(confirmations.end(), Some(Ok(()))));
  });
}

#[test]
fn the_stream_fails_when_the_actor_never_answers() {
  with_streams("AskTimeout", |kit, materializer| {
    let silent = kit.spawn(Behaviors::ignore::<Quote>());
    let quotes = quote_flow(1, &silent, dilated(kit, Duration::from_millis(10))).expect("the flow is built");
    let prices = CollectingSubscriber::new();
    let source = Source::single("pen".to_owned()).via(quotes);
    source.run_with(&prices.sink(), materializer.stream_materializer()).expect("the stream runs");

    drain(materializer, &prices);
    let clock = kit.create_test_probe::<()>();
    clock.await_assert_within(LIMIT, || assert!(prices.end().is_some(), "the ask has not timed out"));

    let error = failure_of(&prices).to_string();
    assert!(error.starts_with("Ask timed out on [Actor"), "{error}");
  });
}

#[test]
fn the_stream_fails_when_the_actor_stops() {
  with_streams("AskTerminated", |kit, materializer| {
    let output = kit.create_test_probe::<String>();
    let desk = kit.spawn(price_desk(2, output.actor_ref().clone()));
    let quotes = quote_flow(1, &desk, dilated(kit, LIMIT)).expect("the flow is built");
    let prices = CollectingSubscriber::new();
    let source = Source::maybe().via(quotes);
    source.run_with(&prices.sink(), materializer.stream_materializer()).expect("the stream runs");
    drain(materializer, &prices);

    kit.stop(&desk);
    settle(materializer);

    let error = failure_of(&prices);
    assert!(error.downcast_ref::<WatchedActorTerminatedError>().is_some(), "{error:?}");
  });
}

#[test]
fn a_parallelism_below_one_is_rejected() {
  with_streams("AskNoParallelism", |kit, _| {
    let desk = kit.spawn(Behaviors::ignore::<Quote>());
    for parallelism in [0, -1] {
      let error = quote_flow(parallelism, &desk, dilated(kit, LIMIT)).err().expect("the flow is rejected");
      assert!(error.downcast_ref::<IllegalArgumentError>().is_some(), "{error:?}");
    }
  });
}
