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

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/AggregatorTest.java`
//! and `Aggregator.java` (3 cases).
//!
//! The Java `AbstractBehavior` samples are modeled with `ExtensibleBehavior`,
//! `BigDecimal` with an integer, and `ActorRef<Object>` with a reference to
//! `Box<dyn Any + Send>`.

use std::{
  any::Any,
  mem,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::ActorContext,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe, TestKitSettings};

fn dilated(duration: Duration) -> Duration {
  TestKitSettings::new().dilated(duration)
}

/// The receive timeout message is cloned, so a reply travels in a shared slot
/// that the aggregator empties.
enum AggregatorCommand<R> {
  ReceiveTimeout,
  WrappedReply(Arc<Mutex<Option<R>>>),
}

impl<R> AggregatorCommand<R> {
  fn wrapped_reply(reply: R) -> Self {
    Self::WrappedReply(Arc::new(Mutex::new(Some(reply))))
  }
}

impl<R> Clone for AggregatorCommand<R> {
  fn clone(&self) -> Self {
    match self {
      | Self::ReceiveTimeout => Self::ReceiveTimeout,
      | Self::WrappedReply(slot) => Self::WrappedReply(Arc::clone(slot)),
    }
  }
}

type AggregateReplies<R, A> = Arc<dyn Fn(Vec<R>) -> A + Send + Sync>;

// Aggregator.java L30-114
struct Aggregator<R, A> {
  expected_replies: usize,
  reply_to: ActorRef<A>,
  aggregate_replies: AggregateReplies<R, A>,
  replies: Mutex<Vec<R>>,
}

impl<R: Send + 'static, A: Send + 'static> Aggregator<R, A> {
  fn create(
    send_requests: impl Fn(ActorRef<R>) + Send + Sync + 'static,
    expected_replies: usize,
    reply_to: ActorRef<A>,
    aggregate_replies: impl Fn(Vec<R>) -> A + Send + Sync + 'static,
    timeout: Duration,
  ) -> Behavior<AggregatorCommand<R>> {
    let aggregate_replies: AggregateReplies<R, A> = Arc::new(aggregate_replies);
    Behaviors::setup(move |context: &mut dyn ActorContext<AggregatorCommand<R>>| {
      context.set_receive_timeout(timeout, AggregatorCommand::ReceiveTimeout);
      send_requests(context.message_adapter(AggregatorCommand::wrapped_reply));
      Behavior::from_extensible(Arc::new(Self {
        expected_replies,
        reply_to: reply_to.clone(),
        aggregate_replies: Arc::clone(&aggregate_replies),
        replies: Mutex::new(Vec::new()),
      }))
    })
  }

  fn on_reply(&self, reply: R) -> Behavior<AggregatorCommand<R>> {
    let received = {
      let mut replies = self.replies.lock().expect("lock replies");
      replies.push(reply);
      replies.len()
    };
    if received == self.expected_replies {
      self.finish()
    } else {
      Behaviors::same()
    }
  }

  fn finish(&self) -> Behavior<AggregatorCommand<R>> {
    let replies = mem::take(&mut *self.replies.lock().expect("lock replies"));
    self.reply_to.tell((self.aggregate_replies)(replies));
    Behaviors::stopped()
  }
}

impl<R: Send + 'static, A: Send + 'static> ExtensibleBehavior<AggregatorCommand<R>> for Aggregator<R, A> {
  fn receive(
    &self,
    _context: &mut dyn ActorContext<AggregatorCommand<R>>,
    command: AggregatorCommand<R>,
  ) -> Result<Behavior<AggregatorCommand<R>>, ActorError> {
    Ok(match command {
      | AggregatorCommand::WrappedReply(slot) => {
        self.on_reply(slot.lock().expect("lock reply").take().expect("a reply is received once"))
      },
      | AggregatorCommand::ReceiveTimeout => self.finish(),
    })
  }

  fn receive_signal(
    &self,
    _context: &mut dyn ActorContext<AggregatorCommand<R>>,
    _signal: &Signal,
  ) -> Result<Behavior<AggregatorCommand<R>>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

#[derive(Debug)]
struct Hotel1RequestQuote {
  reply_to: ActorRef<Hotel1Quote>,
}

struct Hotel1Quote {
  hotel: String,
  price: i64,
}

#[derive(Debug)]
struct Hotel2RequestPrice {
  reply_to: ActorRef<Hotel2Price>,
}

struct Hotel2Price {
  hotel: String,
  price: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Quote {
  hotel: String,
  price: i64,
}

#[derive(Clone, Debug)]
struct AggregatedQuotes {
  quotes: Vec<Quote>,
}

// AggregatorTest.java L107-177: IllustrateUsage.HotelCustomer
struct HotelCustomer;

impl HotelCustomer {
  fn create(hotel1: ActorRef<Hotel1RequestQuote>, hotel2: ActorRef<Hotel2RequestPrice>) -> Behavior<AggregatedQuotes> {
    Behaviors::setup(move |context: &mut dyn ActorContext<AggregatedQuotes>| {
      let (hotel1, hotel2) = (hotel1.clone(), hotel2.clone());
      let send_requests = move |reply_to: ActorRef<Box<dyn Any + Send>>| {
        hotel1.tell(Hotel1RequestQuote { reply_to: reply_to.unsafe_upcast() });
        hotel2.tell(Hotel2RequestPrice { reply_to: reply_to.unsafe_upcast() });
      };
      let aggregator = Aggregator::create(
        send_requests,
        2,
        context.self_ref(),
        Self::aggregate_replies,
        dilated(Duration::from_secs(5)),
      );
      context.spawn_anonymous(aggregator);
      Behavior::from_extensible(Arc::new(Self))
    })
  }

  fn aggregate_replies(replies: Vec<Box<dyn Any + Send>>) -> AggregatedQuotes {
    let mut quotes: Vec<Quote> = replies.into_iter().map(Self::to_quote).collect();
    quotes.sort_by_key(|quote| quote.price);
    AggregatedQuotes { quotes }
  }

  /// The hotels have different protocols with different replies, which this
  /// converts to the [`Quote`] that the customer understands.
  fn to_quote(reply: Box<dyn Any + Send>) -> Quote {
    match reply.downcast::<Hotel1Quote>() {
      | Ok(quote) => Quote { hotel: quote.hotel, price: quote.price },
      | Err(reply) => {
        let price = reply.downcast::<Hotel2Price>().expect("a reply of a hotel");
        Quote { hotel: price.hotel, price: price.price }
      },
    }
  }
}

impl ExtensibleBehavior<AggregatedQuotes> for HotelCustomer {
  fn receive(
    &self,
    context: &mut dyn ActorContext<AggregatedQuotes>,
    aggregated: AggregatedQuotes,
  ) -> Result<Behavior<AggregatedQuotes>, ActorError> {
    match aggregated.quotes.first() {
      | Some(best) => context.log().info(&format!("Best {best:?}")),
      | None => context.log().info("Best Quote N/A"),
    }
    Ok(Behaviors::same())
  }

  fn receive_signal(
    &self,
    _context: &mut dyn ActorContext<AggregatedQuotes>,
    _signal: &Signal,
  ) -> Result<Behavior<AggregatedQuotes>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

fn strings(texts: &[&str]) -> Vec<String> {
  texts.iter().map(|text| (*text).to_owned()).collect()
}

// `AggregatorTest.testCollectReplies` (AggregatorTest.java:47-68).
#[test]
fn test_collect_replies() {
  let kit = ActorTestKit::new("AggregatorTest");
  let aggregate_probe: TestProbe<Vec<String>> = kit.create_test_probe();
  let send_requests = |reply_to: ActorRef<String>| {
    reply_to.tell("a".to_owned());
    reply_to.tell("b".to_owned());
    reply_to.tell("c".to_owned());
  };

  kit.spawn(Aggregator::create(
    send_requests,
    3,
    aggregate_probe.actor_ref().clone(),
    |replies| replies,
    dilated(Duration::from_secs(3)),
  ));

  aggregate_probe.expect_message(strings(&["a", "b", "c"]));
}

// `AggregatorTest.testTimeout` (AggregatorTest.java:70-91).
#[test]
fn test_timeout() {
  let kit = ActorTestKit::new("AggregatorTest");
  let aggregate_probe: TestProbe<Vec<String>> = kit.create_test_probe();
  let send_requests = |reply_to: ActorRef<String>| {
    reply_to.tell("a".to_owned());
    reply_to.tell("c".to_owned());
  };

  kit.spawn(Aggregator::create(
    send_requests,
    3,
    aggregate_probe.actor_ref().clone(),
    |replies| replies,
    dilated(Duration::from_secs(1)),
  ));

  // Upstream passes 100 ms, which is also the default of the probe.
  aggregate_probe.expect_no_message();
  aggregate_probe.expect_message(strings(&["a", "c"]));
}

// `AggregatorTest.testUsageExample` (AggregatorTest.java:181-201).
#[test]
fn test_usage_example() {
  let kit = ActorTestKit::new("AggregatorTest");
  let hotel1: TestProbe<Hotel1RequestQuote> = kit.create_test_probe();
  let hotel2: TestProbe<Hotel2RequestPrice> = kit.create_test_probe();
  let spy: TestProbe<AggregatedQuotes> = kit.create_test_probe();

  kit.spawn(Behaviors::monitor(
    spy.actor_ref().clone(),
    HotelCustomer::create(hotel1.actor_ref().clone(), hotel2.actor_ref().clone()),
  ));

  hotel1.receive_message().reply_to.tell(Hotel1Quote { hotel: "#1".to_owned(), price: 100 });
  hotel2.receive_message().reply_to.tell(Hotel2Price { hotel: "#2".to_owned(), price: 95 });

  let quotes = spy.receive_message().quotes;
  assert_eq!(quotes[0].hotel, "#2");
  assert_eq!(quotes[1].hotel, "#1");
  assert_eq!(quotes.len(), 2);
}
