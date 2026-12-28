// SPDX-License-Identifier: Apache-2.0

//! Replays the spec of the end of a WebSocket connection on a `TokioEdgeHub` with real connections.
//!
//! The buffers of the sockets are much smaller than a full send queue, so a device that does not read
//! really holds the writes of the gateway up. Everything runs on one thread, so the clock can jump over
//! the connect timeout.

use std::{
  io::{self, ErrorKind},
  net::SocketAddr,
  path::Path,
  time::Duration,
};

use fraktor_actor::adaptor::{spawn_system, SpawnedActorSystem};
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, Identify},
  timing::timeout::Timeout,
};
use fraktor_edge_adaptor_tokio::hub::{EdgeDeviceId, EdgeDisconnectPolicy, TokioEdgeHub};
use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage},
  wire::EdgeFrameDecoder,
};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use fraktor_edge_port::frame::EdgeFrameKind;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};
use tokio::{
  net::{TcpSocket, TcpStream},
  runtime::{Builder, Handle, Runtime},
  task::yield_now,
  time::{advance, pause, resume},
};
use tokio_tungstenite::tungstenite::{Error, Message};

use crate::{
  fixtures::{lookup_device, silent_setup, MessageCollector},
  replay::{agreed_actions, assert_every_divergence, for_each_mutant, Divergence, LoggedDriver, SharedLog, SEED},
  test_time::{dilated, within_deadline},
  websocket_device::WebSocketDevice,
};

const SPEC: &str = "specs/interface/edge_websocket_close_contract.qnt";
const SAMPLES: usize = 40;
const STEPS: usize = 20;
const DEVICE: &str = "device";
const ACTIONS: [&str; 7] = ["close", "comeBack", "fill", "init", "readAfterClose", "readLate", "timePasses"];
/// Profile whose send queue holds a MiB.
const PROFILE: EdgeProfile = EdgeProfile::standard();
/// Messages that fill the send queue. The device grants as much credit.
const BURST: u8 = 64;
/// Size of the socket buffers. The system may round it up.
const BUFFER_BYTES: u32 = 1 << 16;
const TARGET: u32 = 1;
const TARGET_BYTES: usize = size_of::<u32>();
/// Turns that the tasks of the gateway get to write what the sockets have room for.
const TURNS: usize = 1000;

/// What the device and those who look it up can see, named as in the spec.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct Observed {
  online: bool,
  burst: String,
  ending: String,
}

impl Observed {
  fn connected() -> Self {
    Self { online: true, burst: "none".to_owned(), ending: "none".to_owned() }
  }
}

fn payload(number: u8) -> Vec<u8> {
  vec![number; usize::from(PROFILE.max_frame_bytes()) - TARGET_BYTES]
}

struct Scene {
  system: SpawnedActorSystem,
  hub: ActorRef,
  address: SocketAddr,
  device: WebSocketDevice<TcpStream>,
  observed: Observed,
}

impl Scene {
  async fn new() -> Self {
    assert_eq!(u16::from(BURST), PROFILE.initial_credits(), "a burst fills the send queue");
    let socket = TcpSocket::new_v4().expect("socket");
    socket.set_send_buffer_size(BUFFER_BYTES).expect("buffer size");
    socket.bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("bind");
    let listener = socket.listen(1).expect("listen");
    let address = listener.local_addr().expect("address");
    let runtime = Handle::current();
    let (system, hub) = spawn_system(&runtime.clone(), "websocket-close", silent_setup(), |system| {
      let (receiver, _messages) = MessageCollector::spawn(system);
      let hub = TokioEdgeHub::new(runtime, PROFILE, EdgeOfflinePolicy::DropNewest, receiver)
        .with_websocket_listener(listener)
        .with_disconnect_policy(EdgeDisconnectPolicy::StopProxy)
        .with_authenticator(|_| EdgeDeviceId::new(DEVICE));
      system.actor_of(hub.into_props())
    });
    let device = connect(address).await;
    let mut scene = Self { system, hub, address, device, observed: Observed::connected() };
    scene.look_up().await;
    scene
  }

  async fn act(&mut self, action: &str) -> Result {
    match action {
      | "fill" => self.fill().await,
      | "readLate" => self.read_late().await,
      | "close" => self.close().await,
      | "readAfterClose" => self.read_to_the_end(false).await,
      | "timePasses" => {
        pause();
        advance(Duration::from_millis(PROFILE.connect_timeout_millis().into()) * 2).await;
        resume();
        give_turns().await;
        if !self.observed.online {
          let refused = self.is_write_refused();
          self.read_to_the_end(refused).await;
        }
      },
      | "comeBack" => {
        self.device = connect(self.address).await;
        self.observed = Observed::connected();
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    self.look_up().await;
    Ok(())
  }

  /// Tells the device a full send queue, and waits until the sockets have no room for more of it.
  ///
  /// Linux acknowledges bytes late, and the acknowledgement frees room in the socket of the gateway. A
  /// pong that nobody asked for carries it. Otherwise the close message would, and its answer would have
  /// room.
  async fn fill(&mut self) {
    let proxy = lookup_device(&self.hub, DEVICE).await.expect("the device is connected");
    for number in 0..BURST {
      proxy.tell(EdgeMessage::new(EdgeActorId::new(TARGET), payload(number)), proxy.no_sender());
    }
    // The proxy answers this after it has put every message into the send queue.
    let handled = proxy.ask_with_timeout(Identify::new(()), Timeout::new(dilated(Duration::from_secs(5)))).await;
    assert!(handled.is_ok(), "the proxy handles the burst");
    let mut bytes = vec![0; usize::from(BURST) * usize::from(PROFILE.max_frame_bytes())];
    let mut arrived = 0;
    loop {
      self.device.send(Message::Pong(Vec::new().into())).await;
      give_turns().await;
      let peek = self.device.transport().peek(&mut bytes);
      let now = within_deadline("the first bytes of the burst", peek).await.expect("the connection goes on");
      if now == arrived {
        break;
      }
      arrived = now;
    }
    assert!(arrived < bytes.len(), "the sockets must not have room for the whole burst");
    "waiting".clone_into(&mut self.observed.burst);
  }

  async fn read_late(&mut self) {
    let mut payloads = Vec::new();
    while payloads.len() < usize::from(BURST) {
      match self.device.next().await {
        | Some(Ok(Message::Binary(bytes))) => payloads.push(data(&bytes)),
        | other => panic!("the gateway sends the burst first, but sent {other:?}"),
      }
    }
    self.observed.burst = arrival(&payloads);
    self.device.grant(BURST).await;
  }

  /// Sends the close message, and waits until the hub has let the device go. A device that has read
  /// everything reads on.
  async fn close(&mut self) {
    self.device.send(Message::Close(None)).await;
    within_deadline("the hub to notice the end", async {
      while lookup_device(&self.hub, DEVICE).await.is_some() {
        yield_now().await;
      }
    })
    .await;
    if self.observed.burst != "waiting" {
      self.read_to_the_end(false).await;
    }
  }

  /// Writes a byte behind the close message, and tells whether the system refuses it already.
  ///
  /// macOS may drop a reset that reaches a device without room for more bytes. It answers a write to a
  /// connection that is gone with another one, which the device then reads. Linux knows of the first one,
  /// and tells of it only once.
  fn is_write_refused(&self) -> bool {
    let written = self.device.transport().try_write(&[0]).map_err(|error| error.kind());
    match written {
      | Ok(_) => false,
      | Err(ErrorKind::ConnectionReset | ErrorKind::BrokenPipe) => true,
      | Err(other) => panic!("the device cannot write: {other:?}"),
    }
  }

  /// Reads what is left. `refused` tells that the connection is known to have been reset.
  async fn read_to_the_end(&mut self, refused: bool) {
    let mut payloads = Vec::new();
    let mut answered = false;
    let end = loop {
      match self.device.next().await {
        | Some(Ok(Message::Close(_))) => answered = true,
        | Some(Ok(Message::Binary(bytes))) => payloads.push(data(&bytes)),
        | Some(Ok(other)) => panic!("the gateway sends frames only, but sent {other:?}"),
        | Some(Err(error)) => break Some(error),
        | None => break None,
      }
    };
    let reset = refused || matches!(&end, Some(Error::Io(error)) if error.kind() == ErrorKind::ConnectionReset);
    let ending = match (answered, reset) {
      | (true, false) => "answered",
      | (false, true) => "reset",
      | _ => panic!("the end is neither an answer nor a reset: {end:?}, answered: {answered}, refused: {refused}"),
    };
    ending.clone_into(&mut self.observed.ending);
    if self.observed.burst == "waiting" {
      self.observed.burst = arrival(&payloads);
    } else {
      assert!(payloads.is_empty(), "nothing was left to read");
    }
  }

  async fn look_up(&mut self) {
    self.observed.online = lookup_device(&self.hub, DEVICE).await.is_some();
  }

  async fn shutdown(self) {
    let Self { system, device, .. } = self;
    drop(device);
    let ended = within_deadline("the actor system to stop", system.shutdown()).await;
    assert!(ended.is_ok(), "the actor system stops cleanly");
  }
}

/// Connects a device whose socket buffers little, and greets the hub.
async fn connect(address: SocketAddr) -> WebSocketDevice<TcpStream> {
  let socket = TcpSocket::new_v4().expect("socket");
  socket.set_recv_buffer_size(BUFFER_BYTES).expect("buffer size");
  let stream = within_deadline("a connection", socket.connect(address)).await.expect("connect");
  let mut device = WebSocketDevice::upgrade(stream).await;
  device.greet(BURST).await;
  device
}

async fn give_turns() {
  for _ in 0..TURNS {
    yield_now().await;
  }
}

/// Returns the payload of the message in `bytes`, which must hold exactly one frame.
fn data(bytes: &[u8]) -> Vec<u8> {
  let mut decoder = EdgeFrameDecoder::new(PROFILE);
  decoder.push(bytes);
  let frame = decoder.next_frame().expect("a valid frame").expect("a complete frame");
  assert!(decoder.is_empty(), "one message carries one frame");
  assert_eq!(frame.kind(), EdgeFrameKind::Data);
  frame.payload()[TARGET_BYTES..].to_vec()
}

/// Tells how much of a burst has arrived. What has arrived must be its beginning.
fn arrival(payloads: &[Vec<u8>]) -> String {
  assert!(payloads.iter().zip(0..BURST).all(|(found, number)| *found == payload(number)), "the messages keep order");
  let whole = payloads.len() == usize::from(BURST);
  if whole { "whole" } else { "cut" }.to_owned()
}

struct CloseDriver {
  scene: Option<Scene>,
  runtime: Runtime,
}

impl CloseDriver {
  fn new() -> Self {
    let runtime = Builder::new_current_thread().enable_all().build().expect("a runtime");
    Self { scene: None, runtime }
  }

  fn end_scene(&mut self) {
    if let Some(scene) = self.scene.take() {
      self.runtime.block_on(scene.shutdown());
    }
  }
}

impl Drop for CloseDriver {
  fn drop(&mut self) {
    self.end_scene();
  }
}

impl ReplayDriver for CloseDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken().starts_with("init") {
      self.end_scene();
      self.scene = Some(self.runtime.block_on(Scene::new()));
      return Ok(());
    }
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("no hub runs"))?;
    self.runtime.block_on(scene.act(step.action_taken()))
  }

  fn observe_state(&self) -> Result<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(|| io::Error::other("no hub runs"))?;
    Ok(scene.observed.clone())
  }
}

impl Driver for CloseDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<CloseDriver> for Observed {
  fn from_driver(driver: &CloseDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays the walks that start with the action `init` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(init: &str) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(CloseDriver::new(), &log);
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry_id = format!("edge_websocket_close_contract/{init}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("edge_websocket_close {init}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: Some("edge_websocket_close".to_string()),
          init: Some(init.to_string()),
          step: None,
          max_samples: Some(SAMPLES),
          max_steps: Some(STEPS),
          seed: SEED.to_string(),
        },
      };
      run_test(driver, config)
    },
  };
  (outcome, log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_websocket_connection_ends_as_the_spec_says() {
  let (outcome, log) = replay("init");
  assert_eq!(agreed_actions(outcome, log), ACTIONS.map(str::to_owned).into());
}

/// Every walk below breaks one rule of the end of a connection, and must first disagree where the
/// broken rule shows.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn websocket_close_rejects_each_mutant() {
  type Way = (&'static str, &'static [&'static str]);

  let expected: [(&str, &[Way]); 7] = [
    // The model writes the whole queue first, as it does for a TCP device that ends its sending side.
    ("initDrainsAfterClose", &[("readAfterClose", &["burst"]), ("timePasses", &["burst", "ending"])]),
    // The model waits for a device that never reads the answer.
    ("initWaitsForever", &[("timePasses", &["burst", "ending"])]),
    // The model resets a device that reads instead of answering it.
    ("initClosesWithoutAnswer", &[("close", &["ending"])]),
    // The model gives a device that is behind no time to read the answer.
    ("initResetsAtOnce", &[("close", &["burst", "ending"])]),
    // The model takes the device for connected until it has read the answer.
    ("initHidesTheEnd", &[("close", &["online"])]),
    // The model resets a device that is only slow.
    ("initDropsASlowReader", &[("timePasses", &["burst", "ending", "online"])]),
    // The model loses messages of a device that is only slow.
    ("initCutsALateReader", &[("readLate", &["burst"])]),
  ];
  for_each_mutant(&expected, |(mutant, ways)| {
    let (outcome, log) = replay(mutant);
    let allowed: Vec<_> = ways.iter().map(|(action, fields)| Divergence::new(action, fields)).collect();
    assert_every_divergence(mutant, outcome, log, &allowed);
  });
}
