// SPDX-License-Identifier: Apache-2.0

#![cfg(feature = "std")]

use std::any::{type_name, TypeId};
use std::marker::PhantomData;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, Error, Info, LogEvent, LogLevel, LogPublisher, Warning};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::DiagnosticActorLogging;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct First;
struct Second;

struct Logger<Tag>(LogPublisher, PhantomData<fn() -> Tag>);

impl<Tag> Actor for Logger<Tag> {
  fn receive(
    &mut self,
    _context: &mut ActorContext<'_>,
    _message: Message,
  ) -> Result<(), ActorError> {
    for level in [LogLevel::Debug, LogLevel::Info, LogLevel::Warning, LogLevel::Error] {
      self.0.log::<&str>(level, "probe", &[]);
    }
    self.0.error::<_, &str>(Arc::new(12_i32), "cause", &[]);
    Ok(())
  }
}

impl<Tag> DiagnosticActorLogging for Logger<Tag> {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.0
  }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct LogClass {
  numeric: i32,
  actor: Option<(TypeId, &'static str)>,
}

struct ObservedLog {
  source: String,
  class: LogClass,
  level: LogLevel,
  cause: Option<TypeId>,
}

struct Subscriber(Arc<Mutex<Vec<ObservedLog>>>);

impl Actor for Subscriber {
  fn receive(
    &mut self,
    _context: &mut ActorContext<'_>,
    message: Message,
  ) -> Result<(), ActorError> {
    let event = message
      .downcast_ref::<Debug>()
      .map(|event| event as &dyn LogEvent)
      .or_else(|| message.downcast_ref::<Info>().map(|event| event as &dyn LogEvent))
      .or_else(|| message.downcast_ref::<Warning>().map(|event| event as &dyn LogEvent))
      .or_else(|| message.downcast_ref::<Error>().map(|event| event as &dyn LogEvent))
      .expect("subscribed log event");
    self.0.lock().unwrap().push(ObservedLog {
      source: event.log_source().to_owned(),
      class: LogClass {
        numeric: event.log_class(),
        actor: event.actor_log_class().map(|class| (class.type_id(), class.type_name())),
      },
      level: event.level(),
      cause: event.cause_type_id(),
    });
    Ok(())
  }
}

fn spawn<Tag: 'static>(system: &mut ActorSystem, name: &str) -> ActorRef {
  system.actor_of_named(Props::diagnostic(|log| Logger::<Tag>(log, PhantomData)), name).unwrap()
}

fn logs_from(system: &mut ActorSystem, actor: &ActorRef, observed: &Mutex<Vec<ObservedLog>>) -> LogClass {
  actor.tell((), system.dead_letters());
  system.run_until_idle();
  let path = actor.path().to_string();
  let mut observed = observed.lock().unwrap();
  assert_eq!(observed.len(), 5);
  let class = observed[0].class;
  let expected_levels = [LogLevel::Debug, LogLevel::Info, LogLevel::Warning, LogLevel::Error, LogLevel::Error];
  for (index, (event, level)) in observed.drain(..).zip(expected_levels).enumerate() {
    assert_eq!(event.source, path);
    assert_eq!(event.level, level);
    assert_eq!(event.class, class);
    assert_eq!(event.cause, (index == 4).then(TypeId::of::<i32>));
  }
  class
}

#[test]
fn diagnostic_logs_group_by_actor_type_across_different_paths() {
  // The actors log at every level, so the system publishes `Debug` as
  // `pekko.loglevel = DEBUG` makes Pekko's.
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Debug));
  let mut system = ActorSystem::with_setup("ClassProbe", Arc::new(ChannelBoundary::new()), setup);
  let observed = Arc::new(Mutex::new(Vec::new()));
  let inbox = {
    let observed = Arc::clone(&observed);
    system.actor_of_named(Props::new(move || Subscriber(Arc::clone(&observed))), "subscriber").unwrap()
  };
  let stream = system.event_stream();
  for class in
    [EventClass::of::<Debug>(), EventClass::of::<Info>(), EventClass::of::<Warning>(), EventClass::of::<Error>()]
  {
    assert!(stream.subscribe(Some(inbox.clone()), class));
  }
  let first = spawn::<First>(&mut system, "first");
  let same_type = spawn::<First>(&mut system, "same_type");
  let other_type = spawn::<Second>(&mut system, "other_type");
  assert_ne!(first.path(), same_type.path());
  assert_ne!(same_type.path(), other_type.path());

  let first = logs_from(&mut system, &first, &observed);
  let same_type = logs_from(&mut system, &same_type, &observed);
  let other_type = logs_from(&mut system, &other_type, &observed);
  system.terminate();

  assert_eq!(first, same_type);
  assert_ne!(first, other_type, "distinct actor types received the same classification");
  assert_eq!(first.actor, Some((TypeId::of::<Logger<First>>(), type_name::<Logger<First>>())));
  assert_eq!(other_type.actor, Some((TypeId::of::<Logger<Second>>(), type_name::<Logger<Second>>())));
  assert_eq!((first.numeric, other_type.numeric), (3, 3));
}
