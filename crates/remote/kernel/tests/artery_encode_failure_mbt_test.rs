// SPDX-License-Identifier: Apache-2.0

//! Replay `artery_encode_failure_contract.qnt` on the encoder with the serializers of an actor system.

extern crate fraktor_remote_testkit;

mod support {
  mod quint_replay;
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod serializing_system;
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod stage_pipe;

  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Log, Picks, Replayed};
  pub(super) use serializing_system::start_system_with;
  pub(super) use stage_pipe::Pipe;
}

use std::{
  borrow::Cow,
  mem,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    Dropped,
  },
  bytes::byte_string::ByteString,
  event::EventClass,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
    SerializerWithStringManifest,
  },
};
use fraktor_remote_kernel::kernel::{
  artery::codec_stages::EncoderStage,
  control::UniqueAddress,
  envelope::{EnvelopeBufferPool, OutboundEnvelope, OutboundEnvelopePool, PooledFrame, ReusableOutboundEnvelope},
  serialization::{artery::SystemMessageDeliveryEnvelope, MessageSerializer},
};
use fraktor_remote_port::RemoteSerializerPort;
use fraktor_stream_kernel::kernel::async_time::ManualClock;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Result as ReplayResult,
};
use serde_json::{json, Value};
use support::{drive, is_cache_mode, replay_cached, start_system_with, Log, Picks, Pipe, Replayed};

const LIMIT: usize = 512;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
  None,
  /// An overflow of the serializer counts as any other failure.
  OverflowIsUnknown,
  /// Any failure counts as an overflow.
  AllIsOverflow,
  /// The encoder does not see that the message is a system message.
  SystemMessageIsHidden,
}

struct Unbound;
struct WithoutManifest;
struct WithoutBytes;

/// Refuses the messages that are bound to it.
struct RefusingSerializer;

impl RefusingSerializer {
  fn setup() -> ActorSystemSetup {
    ActorSystemSetup::empty().with_setup(SerializationSetup::new(|context| {
      let types = context.types();
      let bound =
        vec![types.register::<WithoutManifest>("WithoutManifest"), types.register::<WithoutBytes>("WithoutBytes")];
      vec![SerializerDetails::new("refusing", Arc::new(Self), bound)]
    }))
  }

  fn refused() -> SerializationError {
    SerializationError::new(SerializationErrorKind::IllegalArgument, "refused")
  }
}

impl Serializer for RefusingSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(666)
  }

  fn class_name(&self) -> &str {
    "RefusingSerializer"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    Some(self)
  }

  fn to_binary(&self, _: &Message) -> Result<Vec<u8>, SerializationError> {
    Err(Self::refused())
  }

  fn deserialize_binary(
    &self,
    _: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Err(Self::refused())
  }
}

impl SerializerWithStringManifest for RefusingSerializer {
  fn manifest(&self, message: &Message) -> Cow<'static, str> {
    self.try_manifest(message).expect("the callers ask for the error")
  }

  fn try_manifest(&self, message: &Message) -> Result<Cow<'static, str>, SerializationError> {
    if message.is::<WithoutManifest>() {
      Err(Self::refused())
    } else {
      Ok(Cow::Borrowed("bytes"))
    }
  }

  fn deserialize_binary_with_manifest(
    &self,
    _: &[u8],
    _: &str,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Err(Self::refused())
  }
}

/// The serializers of the system. The envelope of a system message is written as the message in it, so that it meets
/// the same failures as an ordinary message.
#[derive(Clone)]
struct Unwrapping(Arc<MessageSerializer>, Fault);

impl Unwrapping {
  fn written(message: &Message) -> &Message {
    message.downcast_ref::<SystemMessageDeliveryEnvelope>().map_or(message, SystemMessageDeliveryEnvelope::message)
  }
}

impl RemoteSerializerPort<Message> for Unwrapping {
  type Error = SerializationError;

  fn identifier(&self, message: &Message) -> Result<u32, SerializationError> {
    self.0.identifier(Self::written(message))
  }

  fn manifest<'a>(&'a self, message: &'a Message) -> Result<Cow<'a, str>, SerializationError> {
    self.0.manifest(Self::written(message))
  }

  fn serialize(&self, message: &Message, write: &mut dyn FnMut(&[u8])) -> Result<(), SerializationError> {
    RemoteSerializerPort::serialize(&*self.0, Self::written(message), write)
  }

  fn is_overflow(&self, error: &SerializationError) -> bool {
    match self.1 {
      | Fault::OverflowIsUnknown => false,
      | Fault::AllIsOverflow => true,
      | _ => self.0.is_overflow(error),
    }
  }

  fn deserialize(&self, _: u32, _: &str, _: &[u8]) -> Result<Message, SerializationError> {
    Err(RefusingSerializer::refused())
  }
}

/// What the event stream carried since the last message: the kinds of error, and how much was dropped.
#[derive(Default)]
struct Events {
  errors: Vec<&'static str>,
  dropped: usize,
}

impl Events {
  fn note(&mut self, event: &Message) {
    if event.is::<Dropped>() {
      self.dropped += 1;
      return;
    }
    let text = event.downcast_ref::<Error>().and_then(LogEvent::message).expect("an error with a text").to_string();
    self.errors.push(match text.split(" [").next() {
      | Some("Failed to serialize system message") => "SystemError",
      | Some("Failed to serialize oversized message") => "OversizedError",
      | Some("Failed to serialize message") => "PlainError",
      | _ => panic!("another error: {text}"),
    });
  }

  fn report(&self) -> &'static str {
    match self.errors.as_slice() {
      | [] => "Silent",
      | [one] => one,
      | more => panic!("more than one report: {more:?}"),
    }
  }
}

struct Harness {
  system: ActorSystem,
  events: Arc<Mutex<Events>>,
  frames: Arc<EnvelopeBufferPool>,
  slots: Arc<OutboundEnvelopePool<Message>>,
  encoder: Pipe<ReusableOutboundEnvelope<Message>, PooledFrame>,
  running: bool,
  framed: bool,
  /// How many of the buffer and the slot did not come back after the last message.
  held: usize,
  fault: Fault,
}

impl Harness {
  fn new(fault: Fault) -> Self {
    let mut system = start_system_with(RefusingSerializer::setup());
    let events = Arc::new(Mutex::new(Events::default()));
    let noted = Arc::clone(&events);
    let listener = system.function_ref("events", move |_, event| noted.lock().unwrap().note(&event));
    for class in [EventClass::of::<Error>(), EventClass::of::<Dropped>()] {
      assert!(system.event_stream().subscribe(Some(listener.clone()), class));
    }
    let frames = Arc::new(EnvelopeBufferPool::new(LIMIT, 1));
    let encoder = Self::encoder(&system, &frames, fault);
    let slots = Arc::new(OutboundEnvelopePool::new(1));
    Self { system, events, frames, slots, encoder, running: true, framed: false, held: 0, fault }
  }

  fn encoder(
    system: &ActorSystem,
    frames: &Arc<EnvelopeBufferPool>,
    fault: Fault,
  ) -> Pipe<ReusableOutboundEnvelope<Message>, PooledFrame> {
    let serializer = Unwrapping(Arc::new(MessageSerializer::new(system.downgrade(), LIMIT)), fault);
    let stage = EncoderStage::new(system.downgrade(), 4, Arc::clone(frames), serializer);
    Pipe::with_clock(stage, Arc::new(ManualClock::new(Duration::ZERO)))
  }

  /// A message that leads to `outcome`.
  fn message(outcome: &str) -> Message {
    match outcome {
      | "Written" => Message::new(ByteString::from(vec![42; 8])),
      | "NoSerializer" => Message::new(Unbound),
      | "NoManifest" => Message::new(WithoutManifest),
      | "NoBytes" => Message::new(WithoutBytes),
      | "BufferFull" => Message::new(ByteString::from(vec![42; LIMIT + 1])),
      | "FrameFull" => Message::new(ByteString::from(vec![42; LIMIT])),
      | other => panic!("unknown outcome {other}"),
    }
  }

  fn encode(&mut self, kind: &str, outcome: &str) {
    *self.events.lock().unwrap() = Events::default();
    let mut message = Self::message(outcome);
    if kind == "SystemEnvelope" && self.fault != Fault::SystemMessageIsHidden {
      let peer = UniqueAddress::new(Address::with_host_port("pekko", "peer", "remote", 2500), 4);
      message = Message::new(SystemMessageDeliveryEnvelope::new(message, 1, peer));
    }
    let envelope = OutboundEnvelope::new(message).with_recipient(Arc::from("pekko://peer@remote:2500/user/a"));
    self.encoder.push(self.slots.acquire(envelope));
    self.running = !self.encoder.is_stopped();
    self.framed = self.running && !self.encoder.drain().is_empty();
    self.held = 2 - self.slots.available() - self.frames.available();
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" => *self = Self::new(self.fault),
      | "encode" => {
        let (kind, outcome) = (picks.get::<Value>("k"), picks.get::<Value>("o"));
        self.encode(kind["tag"].as_str().expect("a kind"), outcome["tag"].as_str().expect("an outcome"));
      },
      | "restart" => {
        let stopped = mem::replace(&mut self.encoder, Self::encoder(&self.system, &self.frames, self.fault));
        drop(stopped);
        self.running = true;
        *self.events.lock().unwrap() = Events::default();
      },
      | other => panic!("unknown action {other}"),
    }
  }

  fn observe(&self) -> Value {
    let events = self.events.lock().unwrap();
    json!({"state": {
      "running": self.running,
      "report": {"tag": events.report(), "value": null},
      "framed": self.framed,
      "dropped": events.dropped == 1,
      "held": self.held,
    }})
  }
}

fn replay(fault: Fault) -> (ReplayResult<()>, Log) {
  let (driver, log) = drive("step", Harness::new(fault));
  let outcome = if is_cache_mode() {
    replay_cached(driver, "artery_encode_failure_contract/init")
  } else {
    run_test(
      driver,
      Config {
        test_name: "artery_encode_failure_contract step".to_owned(),
        gen_config: RunConfig {
          spec: "specs/interface/artery_encode_failure_contract.qnt".into(),
          main: None,
          init: Some("init".into()),
          step: Some("step".into()),
          max_samples: Some(16),
          max_steps: Some(20),
          seed: "0x446".into(),
        },
      },
    )
  };
  (outcome, log)
}

#[test]
#[ignore = "requires the Quint runner or cached trace bundle"]
fn artery_encode_failure_matches_quint_spec() {
  let (outcome, log) = replay(Fault::None);
  let expected = ["init", "encode", "restart"].map(str::to_owned).into();
  assert_eq!(log.assert_followed(outcome), expected);
}

#[test]
#[ignore = "requires the Quint runner or cached trace bundle"]
fn artery_encode_failure_rejects_each_mutant() {
  let judged = ["state.report", "state.dropped"];
  for (fault, fields) in [
    (Fault::OverflowIsUnknown, &judged[..]),
    (Fault::AllIsOverflow, &judged),
    (Fault::SystemMessageIsHidden, &["state.report", "state.dropped", "state.running"]),
  ] {
    let (outcome, log) = replay(fault);
    log.assert_rejected(outcome, &["encode"], fields);
  }
}
