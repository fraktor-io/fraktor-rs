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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/AggregatorSpec.scala`
//! and `Aggregator.scala`.
//!
//! Covers all 3 upstream cases (`collect replies`, `timeout if not all replies
//! received`, and `test usage example`).

use std::{
  any::Any,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, TestKitSettings};

enum AggregatorCommand<R> {
  ReceiveTimeout,
  WrappedReply(Arc<Mutex<Option<R>>>),
}

impl<R> Clone for AggregatorCommand<R> {
  fn clone(&self) -> Self {
    match self {
      | Self::ReceiveTimeout => Self::ReceiveTimeout,
      | Self::WrappedReply(slot) => Self::WrappedReply(Arc::clone(slot)),
    }
  }
}

fn aggregator<Reply, Aggregate, SendFn, AggregateFn>(
  send_requests: SendFn,
  expected_replies: usize,
  reply_to: ActorRef<Aggregate>,
  aggregate_replies: AggregateFn,
  timeout: Duration,
) -> Behavior<AggregatorCommand<Reply>>
where
  Reply: Send + 'static,
  Aggregate: Send + 'static,
  SendFn: Fn(ActorRef<Reply>) + Send + Sync + 'static,
  AggregateFn: Fn(Vec<Reply>) -> Aggregate + Send + Sync + 'static,
{
  let send_requests = Arc::new(send_requests);
  let aggregate_replies = Arc::new(aggregate_replies);
  Behaviors::setup(move |context: &mut dyn ActorContext<AggregatorCommand<Reply>>| {
    context.set_receive_timeout(timeout, AggregatorCommand::ReceiveTimeout);
    let reply_adapter =
      context.message_adapter::<Reply>(|reply| AggregatorCommand::WrappedReply(Arc::new(Mutex::new(Some(reply)))));
    send_requests(reply_adapter);

    let replies: Arc<Mutex<Vec<Reply>>> = Arc::new(Mutex::new(Vec::new()));
    let reply_to = reply_to.clone();
    let aggregate_replies = Arc::clone(&aggregate_replies);
    Behaviors::receive_message(move |message| match message {
      | AggregatorCommand::WrappedReply(slot) => {
        let Some(reply) = slot.lock().expect("lock reply").take() else {
          return Behaviors::same();
        };
        let mut guard = replies.lock().expect("lock replies");
        guard.push(reply);
        if guard.len() == expected_replies {
          let collected = std::mem::take(&mut *guard);
          drop(guard);
          let result = aggregate_replies(collected);
          reply_to.tell(result);
          Behaviors::stopped()
        } else {
          Behaviors::same()
        }
      },
      | AggregatorCommand::ReceiveTimeout => {
        let collected = std::mem::take(&mut *replies.lock().expect("lock replies"));
        let result = aggregate_replies(collected);
        reply_to.tell(result);
        Behaviors::stopped()
      },
    })
  })
}

fn dilated(duration: Duration) -> Duration {
  TestKitSettings::new().dilated(duration)
}

#[derive(Debug)]
struct Hotel1RequestQuote {
  reply_to: ActorRef<Hotel1Quote>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Hotel1Quote {
  hotel: String,
  price: i64,
}

#[derive(Debug)]
struct Hotel2RequestPrice {
  reply_to: ActorRef<Hotel2Price>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Hotel2Price {
  hotel: String,
  price: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CustomerQuote {
  hotel: String,
  price: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum HotelCustomerCommand {
  AggregatedQuotes(Vec<CustomerQuote>),
}

fn hotel_customer(
  hotel1: ActorRef<Hotel1RequestQuote>,
  hotel2: ActorRef<Hotel2RequestPrice>,
) -> Behavior<HotelCustomerCommand> {
  Behaviors::setup(move |context: &mut dyn ActorContext<HotelCustomerCommand>| {
    let hotel1 = hotel1.clone();
    let hotel2 = hotel2.clone();
    context.spawn_anonymous(aggregator::<Box<dyn Any + Send>, HotelCustomerCommand, _, _>(
      move |reply_to| {
        hotel1.tell(Hotel1RequestQuote { reply_to: reply_to.unsafe_upcast::<Hotel1Quote>() });
        hotel2.tell(Hotel2RequestPrice { reply_to: reply_to.unsafe_upcast::<Hotel2Price>() });
      },
      2,
      context.self_ref().clone(),
      |replies| {
        let mut quotes: Vec<CustomerQuote> = replies
          .into_iter()
          .map(|reply| match reply.downcast::<Hotel1Quote>() {
            | Ok(quote) => CustomerQuote { hotel: quote.hotel, price: quote.price },
            | Err(reply) => match reply.downcast::<Hotel2Price>() {
              | Ok(price) => CustomerQuote { hotel: price.hotel, price: price.price },
              | Err(_) => panic!("Unknown reply"),
            },
          })
          .collect();
        quotes.sort_by_key(|quote| quote.price);
        HotelCustomerCommand::AggregatedQuotes(quotes)
      },
      dilated(Duration::from_secs(5)),
    ));

    Behaviors::receive(|context, message| match message {
      | HotelCustomerCommand::AggregatedQuotes(quotes) => {
        if let Some(best) = quotes.first() {
          context.log().info(&format!("Best {best:?}"));
        } else {
          context.log().info("Best Quote N/A");
        }
        Behaviors::same()
      },
    })
  })
}

// "Aggregator" must "collect replies" (AggregatorSpec.scala:86-95).
#[test]
fn collect_replies() {
  let kit = ActorTestKit::new("AggregatorSpec-collect");
  let aggregate_probe: TestProbe<Vec<String>> = kit.create_test_probe();
  kit.spawn(aggregator(
    |reply_to: ActorRef<String>| {
      reply_to.tell("a".to_owned());
      reply_to.tell("b".to_owned());
      reply_to.tell("c".to_owned());
    },
    3,
    aggregate_probe.actor_ref().clone(),
    |replies| replies,
    dilated(Duration::from_secs(3)),
  ));
  aggregate_probe.expect_message(vec!["a".to_owned(), "b".to_owned(), "c".to_owned()]);
}

// "Aggregator" must "timeout if not all replies received" (AggregatorSpec.scala:97-106).
#[test]
fn timeout_if_not_all_replies_received() {
  let kit = ActorTestKit::new("AggregatorSpec-timeout");
  let aggregate_probe: TestProbe<Vec<String>> = kit.create_test_probe();
  kit.spawn(aggregator(
    |reply_to: ActorRef<String>| {
      reply_to.tell("a".to_owned());
      reply_to.tell("c".to_owned());
    },
    3,
    aggregate_probe.actor_ref().clone(),
    |replies| replies,
    dilated(Duration::from_secs(1)),
  ));
  aggregate_probe.expect_no_message_within(dilated(Duration::from_millis(100)));
  aggregate_probe.expect_message(vec!["a".to_owned(), "c".to_owned()]);
}

// "Aggregator" must "test usage example" (AggregatorSpec.scala:108-123).
#[test]
fn test_usage_example() {
  let kit = ActorTestKit::new("AggregatorSpec-usage");
  let hotel1: TestProbe<Hotel1RequestQuote> = kit.create_test_probe();
  let hotel2: TestProbe<Hotel2RequestPrice> = kit.create_test_probe();
  let spy: TestProbe<HotelCustomerCommand> = kit.create_test_probe();

  kit.spawn(Behaviors::monitor(
    spy.actor_ref().clone(),
    hotel_customer(hotel1.actor_ref().clone(), hotel2.actor_ref().clone()),
  ));

  hotel1.receive_message().reply_to.tell(Hotel1Quote { hotel: "#1".to_owned(), price: 100 });
  hotel2.receive_message().reply_to.tell(Hotel2Price { hotel: "#2".to_owned(), price: 95 });

  let HotelCustomerCommand::AggregatedQuotes(quotes) = spy.receive_message();
  assert_eq!(quotes.len(), 2);
  assert_eq!(quotes[0], CustomerQuote { hotel: "#2".to_owned(), price: 95 });
  assert_eq!(quotes[1], CustomerQuote { hotel: "#1".to_owned(), price: 100 });
}
