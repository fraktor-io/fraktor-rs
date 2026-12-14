// SPDX-License-Identifier: Apache-2.0

//! Stream quickstart: `Source`, `Flow`, `Sink`, `RunnableGraph`, and demand-driven delivery.
//!
//! Teaches:
//! - Building a `Source` (`Source::single`, `Source::from_vec`, `Source::from_vec_then_fail`)
//! - Materializing a `Flow` transform (`Flow::from_function`, `Flow::materialize_with_attrs`)
//! - Connecting a `Source` to a `Sink` (`Sink::from_subscriber`, `Sink::as_publisher`) via `to_mat`
//!   and `run_with`
//! - Pulling elements with explicit Reactive Streams demand (`Subscription::request`)
//! - Observing normal completion, error propagation, and `StreamMaterializer::shutdown`
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/stream/QuickStartDocSpec.scala`
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_quickstart_sample`

extern crate fraktor_actor;

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
};

use fraktor_examples::run_example;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{Publisher, Subscriber, Subscription},
  dsl::{Flow, Sink, Source},
  error::StreamError,
  materializer::StreamMaterializer,
};

struct CollectorState<T> {
  subscription: Option<Arc<dyn Subscription>>,
  items: Vec<T>,
  completed: bool,
  error: Option<String>,
}

struct CollectingSubscriber<T> {
  state: Mutex<CollectorState<T>>,
  transform: Mutex<Box<dyn FnMut(T) -> T + Send>>,
}

impl<T: Send + 'static> CollectingSubscriber<T> {
  fn new(transform: Box<dyn FnMut(T) -> T + Send>) -> Arc<Self> {
    Arc::new(Self {
      state: Mutex::new(CollectorState { subscription: None, items: Vec::new(), completed: false, error: None }),
      transform: Mutex::new(transform),
    })
  }

  fn request(&self, n: i64) {
    let sub = self.state.lock().ok().and_then(|guard| guard.subscription.clone());
    if let Some(subscription) = sub {
      subscription.request(n);
    }
  }

  fn snapshot(&self) -> (Vec<T>, bool, Option<String>)
  where
    T: Clone,
  {
    match self.state.lock() {
      | Ok(guard) => (guard.items.clone(), guard.completed, guard.error.clone()),
      | Err(_) => (Vec::new(), false, Some(String::from("collector lock poisoned"))),
    }
  }
}

impl<T: Send + 'static> Subscriber<T> for CollectingSubscriber<T> {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
    if let Ok(mut guard) = self.state.lock() {
      guard.subscription = Some(subscription);
    }
  }

  fn on_next(&self, element: T) {
    let transformed = match self.transform.lock() {
      | Ok(mut func) => func(element),
      | Err(_) => element,
    };
    if let Ok(mut guard) = self.state.lock() {
      guard.items.push(transformed);
    }
  }

  fn on_error(&self, error: StreamError) {
    if let Ok(mut guard) = self.state.lock() {
      guard.error = Some(error.to_string());
    }
  }

  fn on_complete(&self) {
    if let Ok(mut guard) = self.state.lock() {
      guard.completed = true;
    }
  }
}

fn run_single_source(mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let subscriber = CollectingSubscriber::new(Box::new(|value: i32| value));
  let graph = Source::single(42_i32).to_mat(Sink::from_subscriber(Arc::clone(&subscriber) as Arc<dyn Subscriber<i32>>));
  let () = graph.run(mat);

  subscriber.request(1);
  let (items, completed, error) = subscriber.snapshot();
  writeln!(out, "single: items={items:?} completed={completed} error={error:?}")
}

fn run_vec_with_flow(mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let flow = Flow::from_function(|value: i32| value * 10, "scale-x10");
  let (transform, flow_label) = flow
    .materialize_with_attrs(mat, &Attributes::none())
    .map_err(|err| io::Error::other(format!("flow materialization failed: {err}")))?;

  let subscriber = CollectingSubscriber::new(transform);
  let publisher = Source::from_vec(vec![1_i32, 2, 3, 4]).run_with(&Sink::as_publisher(false), mat);
  publisher.subscribe(Arc::clone(&subscriber) as Arc<dyn Subscriber<i32>>);

  subscriber.request(2);
  let (first_batch, first_done, _) = subscriber.snapshot();
  writeln!(out, "flow({flow_label}) after request(2): items={first_batch:?} completed={first_done}")?;

  subscriber.request(2);
  let (all_items, all_done, error) = subscriber.snapshot();
  writeln!(out, "flow({flow_label}) after request(2): items={all_items:?} completed={all_done} error={error:?}")
}

fn run_failing_source(mat: &StreamMaterializer, out: &mut dyn Write) -> io::Result<()> {
  let subscriber = CollectingSubscriber::new(Box::new(|value: i32| value));
  let source = Source::from_vec_then_fail(vec![7_i32, 8], StreamError::from_message("upstream boom"));
  let () = source.run_with(&Sink::from_subscriber(Arc::clone(&subscriber) as Arc<dyn Subscriber<i32>>), mat);

  subscriber.request(4);
  let (items, completed, error) = subscriber.snapshot();
  writeln!(out, "failing: items={items:?} completed={completed} error={error:?}")
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let mat = StreamMaterializer::defaults();
  run_single_source(&mat, out)?;
  run_vec_with_flow(&mat, out)?;
  run_failing_source(&mat, out)?;

  mat.shutdown();
  writeln!(out, "materializer: is_shutdown={} retained={}", mat.is_shutdown(), mat.retained_count())
}

fn main() -> io::Result<()> {
  run_example(run)
}
