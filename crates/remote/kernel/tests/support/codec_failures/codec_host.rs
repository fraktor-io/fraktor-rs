// SPDX-License-Identifier: Apache-2.0

//! The real encoder, decoder and deserializer on the real interpreter, with pools and an event stream.

use std::{
  error::Error as StdError,
  mem,
  sync::{atomic::Ordering, Arc, Mutex},
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{Error, LogEvent},
  },
  event::EventClass,
  message::Message,
};
use fraktor_remote_kernel::kernel::{
  artery::codec_stages::{DecoderStage, DeserializerStage, EncoderStage},
  control::UniqueAddress,
  envelope::{
    EnvelopeBufferPool, LaneEnvelope, OutboundEnvelope, OutboundEnvelopePool, PooledFrame, ReusableOutboundEnvelope,
  },
  serialization::artery::SystemMessageDeliveryEnvelope,
};
use fraktor_stream_kernel::kernel::{
  async_time::ManualClock,
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::TypedFlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};

use super::{
  super::{
    scripted_failure::{FailureKind, ScriptedFailure},
    serializing_system,
    stage_pipe::Pipe,
  },
  scripted_serializer::ScriptedSerializer,
};

/// An error event, with the text and the kind of its cause.
#[derive(Debug, PartialEq, Eq)]
pub struct Logged {
  pub text: String,
  pub cause: String,
  pub kind: Option<FailureKind>,
  /// How often the cause was asked for its text.
  pub texts: Option<usize>,
}

/// What became of a message.
#[derive(Debug, PartialEq, Eq)]
pub enum Sent {
  Arrived(String),
  /// It has a frame, which this host does not read.
  Framed,
  Lost,
  /// The stage failed. The kind is the one of the typed source of the failure.
  StageFailed(Option<FailureKind>),
}

struct Upstream;

impl OutHandler for Upstream {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

#[derive(Default)]
struct Outcome {
  frames: Vec<PooledFrame>,
  failure: Option<StreamError>,
}

struct Outlet(Arc<Mutex<Outcome>>);

impl InHandler for Outlet {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().frames.push(cx.grab(InletId::new(0))?);
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().unwrap().failure = Some(error);
    Ok(())
  }
}

/// The encoder between an upstream and a sink that keeps the failure of the stage.
struct Encoder {
  graph: GraphInterpreter,
  outcome: Arc<Mutex<Outcome>>,
}

impl Encoder {
  fn new(stage: impl TypedFlowStage<In = ReusableOutboundEnvelope<Message>, Out = PooledFrame>) -> Self {
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let cx = CreateContext::new(&attributes, &env).with_stage_id(1);
    let (encoder, _) = stage.create_logic_and_materialized_value(0, 1, &cx).expect("a stage");
    let outcome = Arc::new(Mutex::new(Outcome::default()));
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Upstream));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Outlet(outcome.clone())));
    let edge = |from, to| Connection::new(Some((from, 0)), Some((to, 0)));
    let mut graph = GraphInterpreter::new(vec![source, encoder, sink], vec![edge(0, 1), edge(1, 2)]);
    graph.init();
    graph.execute(100);
    graph.with_stage_context(2, |cx| cx.pull(InletId::new(0)).expect("the first demand")).expect("the sink");
    graph.execute(100);
    Self { graph, outcome }
  }

  fn run(&mut self, envelope: ReusableOutboundEnvelope<Message>) -> Result<Option<PooledFrame>, StreamError> {
    let push = |cx: &mut StageContext<'_>| cx.push(OutletId::new(0), envelope).expect("demand from the encoder");
    self.graph.with_stage_context(0, push).expect("the source");
    self.graph.execute(100);
    let mut outcome = self.outcome.lock().unwrap();
    outcome.failure.take().map_or_else(|| Ok(outcome.frames.pop()), Err)
  }
}

pub struct CodecHost {
  system: Option<ActorSystem>,
  pub serializer: ScriptedSerializer,
  logged: Arc<Mutex<Vec<Logged>>>,
  slots: Arc<OutboundEnvelopePool<Message>>,
  frames: Arc<EnvelopeBufferPool>,
  encoder: Encoder,
  decoder: Pipe<PooledFrame, LaneEnvelope<PooledFrame>>,
  deserializer: Pipe<LaneEnvelope<PooledFrame>, LaneEnvelope<Message>>,
}

fn kind_of(source: Option<&(dyn StdError + 'static)>) -> Option<FailureKind> {
  source.and_then(|source| source.downcast_ref::<ScriptedFailure>()).map(|failure| failure.kind)
}

impl CodecHost {
  pub fn new() -> Self {
    let mut system = serializing_system::start_system();
    let logged = Arc::new(Mutex::new(Vec::new()));
    let noted = logged.clone();
    let listener = system.function_ref("errors", move |_, message| {
      let error = message.downcast_ref::<Error>().expect("an error");
      let text = error.message().unwrap_or_default().to_owned();
      let cause = error.cause_message().unwrap_or_default().to_owned();
      let read = |failure: &ScriptedFailure| (failure.kind, failure.texts.load(Ordering::Relaxed));
      let (kind, texts) = error.with_cause_ref(read).expect("nobody else reads the cause").unzip();
      assert_eq!(error.is_cause::<ScriptedFailure>(), kind.is_some());
      noted.lock().unwrap().push(Logged { text, cause, kind, texts });
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
    let weak = system.downgrade();
    let serializer = ScriptedSerializer::default();
    let frames = Arc::new(EnvelopeBufferPool::new(512, 1));
    let clock = || Arc::new(ManualClock::new(Duration::ZERO));
    Self {
      logged,
      slots: Arc::new(OutboundEnvelopePool::new(1)),
      encoder: Encoder::new(EncoderStage::new(weak.clone(), 4, frames.clone(), serializer.clone())),
      decoder: Pipe::with_clock(DecoderStage::new(weak.clone(), |_| None, || 0), clock()),
      deserializer: Pipe::with_clock(DeserializerStage::new(weak, serializer.clone()), clock()),
      frames,
      serializer,
      system: Some(system),
    }
  }

  pub fn end_system(&mut self) {
    drop(self.system.take());
  }

  pub fn take_logged(&self) -> Vec<Logged> {
    mem::take(&mut self.logged.lock().unwrap())
  }

  fn encode(&mut self, message: Message) -> Result<Option<PooledFrame>, Option<FailureKind>> {
    let lease = self.slots.acquire(OutboundEnvelope::new(message));
    self.encoder.run(lease).map_err(|failure| kind_of(failure.source()))
  }

  /// Sends an ordinary message through both directions.
  pub fn send(&mut self, text: &str) -> Sent {
    let frame = match self.encode(Message::new(text.to_owned())) {
      | Ok(Some(frame)) => frame,
      | Ok(None) => return Sent::Lost,
      | Err(kind) => return Sent::StageFailed(kind),
    };
    let decoded = self.decoder.run(frame).pop().expect("a header");
    let arrived = self.deserializer.run(decoded).pop();
    arrived
      .map_or(Sent::Lost, |envelope| Sent::Arrived(envelope.message.downcast_ref::<String>().expect("a text").clone()))
  }

  /// Sends a message that the encoder takes for a system message.
  pub fn send_system(&mut self, text: &str) -> Sent {
    let peer = UniqueAddress::new(Address::with_host_port("pekko", "peer", "remote", 2500), 4);
    let envelope = SystemMessageDeliveryEnvelope::new(Message::new(text.to_owned()), 1, peer);
    match self.encode(Message::new(envelope)) {
      | Ok(Some(_)) => Sent::Framed,
      | Ok(None) => Sent::Lost,
      | Err(kind) => Sent::StageFailed(kind),
    }
  }

  pub fn assert_returned(&self) {
    assert_eq!((self.slots.available(), self.frames.available()), (1, 1), "a slot or a frame is still held");
  }
}
