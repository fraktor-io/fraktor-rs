// SPDX-License-Identifier: Apache-2.0

//! Replays `crates/stream/kernel/specs/impl/stream_tcp_echo_example_impl.qnt` on the socket of the
//! `stream_tcp_echo` example, over real loopback connections.

mod support {
  mod replay_log;
  pub(super) use replay_log::{differences_after, Compared, Differences, Fields, SharedLog};
}

use std::{
  collections::BTreeSet,
  io::{self, ErrorKind, Read, Write},
  net::{Ipv4Addr, Shutdown, TcpListener, TcpStream},
  path::Path,
  result::Result as StdResult,
  thread,
  time::{Duration, Instant},
};

// Link the default std execution host: the examples library also uses the actor and stream kernels.
use fraktor_actor as _;
use fraktor_examples::stream_tcp_echo::LoopbackSocket;
use fraktor_stream_port::{
  tcp::{TcpCloseCommand, TcpConnectionEvent, TcpConnectionPort},
  IoErrorKind,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};
use socket2::SockRef;

use support::{differences_after, Compared, Differences, Fields, SharedLog};

/// How long the loopback interface may take to deliver something.
const DELIVERY_LIMIT: Duration = Duration::from_secs(10);
/// Number of walks, and the most steps of each.
const WALKS: (usize, usize) = (100, 12);
const MUTANT_WALKS: (usize, usize) = (40, 8);

fn tag<'de, D: Deserializer<'de>>(deserializer: D) -> StdResult<String, D::Error> {
  #[derive(Deserialize)]
  struct Tag {
    tag: String,
  }
  Tag::deserialize(deserializer).map(|value| value.tag)
}

/// What the stage and the peer can see, as the contract of the model names it.
#[derive(Clone, Debug, Deserialize)]
struct Seen {
  #[serde(deserialize_with = "tag")]
  event: String,
  refused: usize,
  delivered: u8,
  arrived: u8,
  #[serde(deserialize_with = "tag")]
  noticed: String,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("event", self.event.clone()),
      ("refused", self.refused.to_string()),
      ("delivered", self.delivered.to_string()),
      ("arrived", self.arrived.to_string()),
      ("noticed", self.noticed.clone()),
    ]
  }
}

/// Waits until the loopback interface has delivered what the peer did.
fn await_delivery(mut delivered: impl FnMut() -> bool) -> io::Result<()> {
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(DELIVERY_LIMIT);
  while !delivered() {
    if Instant::now() >= deadline {
      return Err(ErrorKind::TimedOut.into());
    }
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
  }
  Ok(())
}

fn reset(stream: TcpStream) -> io::Result<()> {
  SockRef::from(&stream).set_linger(Some(Duration::ZERO))
}

struct Scene {
  socket: LoopbackSocket,
  /// A second handle to the stream of `socket`, which only looks at what has been delivered. An abort needs
  /// the last handle.
  wire: Option<TcpStream>,
  /// `None` once it has reset the connection.
  peer: Option<TcpStream>,
  peer_finished: bool,
  /// Size of the write that has no acknowledgement yet.
  unacknowledged: Option<usize>,
  /// Payloads that the socket has accepted, and messages that the peer has sent.
  written: u8,
  sent: u8,
  seen: Seen,
}

impl Scene {
  fn new() -> io::Result<Self> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let stream = TcpStream::connect(listener.local_addr()?)?;
    let (peer, _) = listener.accept()?;
    peer.set_read_timeout(Some(TestTimeFactor::from_env().dilated(DELIVERY_LIMIT)))?;
    let wire = stream.try_clone()?;
    let seen = Seen { event: "Quiet".to_owned(), refused: 0, delivered: 0, arrived: 0, noticed: "Open".to_owned() };
    Ok(Self {
      socket: LoopbackSocket::new(stream)?,
      wire: Some(wire),
      peer: Some(peer),
      peer_finished: false,
      unacknowledged: None,
      written: 0,
      sent: 0,
      seen,
    })
  }

  fn act(&mut self, action: &str) -> Result {
    "Quiet".clone_into(&mut self.seen.event);
    match action {
      | "writePayload" | "mutantWritesAfterClose" | "mutantRefusesResetAsClosed" => {
        self.write(vec![self.written + 1])?;
      },
      | "writeNothing" => self.write(Vec::new())?,
      | "closeBoth" | "lateClose" => self.socket.close(TcpCloseCommand::Close),
      | "confirmedClose" | "lateConfirmedClose" => self.socket.close(TcpCloseCommand::ConfirmedClose),
      | "abort" | "lateAbort" => self.abort(),
      | "mutantCloseReplacesAbort" => {
        self.socket.close(TcpCloseCommand::Close);
        self.poll()?;
      },
      | "mutantLateAbortResets" => {
        self.abort();
        self.seen.noticed = self.look()?;
      },
      | "mutantAbortFlushes" => {
        self.abort();
        self.poll()?;
      },
      | "resume" => self.socket.resume_reading(),
      | "poll"
      | "mutantClosesBeforeWrite"
      | "mutantConfirmsAlone"
      | "mutantForgetsConfirmedClose"
      | "mutantWaitsForLostPeer"
      | "mutantReadsUnasked"
      | "mutantEndsTwice" => self.poll()?,
      | "peerSends" => {
        self.sent += 1;
        let message = [self.sent];
        self.peer()?.write_all(&message)?;
        self.await_input()?;
      },
      | "peerFinishes" => {
        self.peer()?.shutdown(Shutdown::Write)?;
        self.peer_finished = true;
        self.await_input()?;
      },
      | "peerResets" => {
        reset(self.peer.take().ok_or_else(|| io::Error::other("the peer has gone"))?)?;
        // A socket has no peer any more once the reset has arrived. To read or peek would use up the error.
        let wire = self.wire()?;
        await_delivery(|| wire.peer_addr().is_err())?;
      },
      | "peerLooks" | "mutantAbortFinishes" => self.seen.noticed = self.look()?,
      | "rest" => {},
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn peer(&mut self) -> io::Result<&mut TcpStream> {
    self.peer.as_mut().ok_or_else(|| io::Error::other("the peer has gone"))
  }

  fn wire(&self) -> io::Result<&TcpStream> {
    self.wire.as_ref().ok_or_else(|| io::Error::other("the connection has been aborted"))
  }

  /// Waits until a read finds the next message, or the end of the peer when no message is left.
  fn await_input(&self) -> io::Result<()> {
    let wire = self.wire()?;
    await_delivery(|| !matches!(wire.peek(&mut [0]), Err(error) if error.kind() == ErrorKind::WouldBlock))
  }

  fn write(&mut self, bytes: Vec<u8>) -> io::Result<()> {
    let size = bytes.len();
    if let Err(error) = self.socket.write(bytes) {
      self.seen.refused += 1;
      self.seen.event = match error.kind() {
        | IoErrorKind::Closed => "RefusedAsClosed".to_owned(),
        | IoErrorKind::Other => "RefusedAsReset".to_owned(),
        | other => return Err(io::Error::other(format!("a write was refused as {other:?}"))),
      };
      return Ok(());
    }
    self.written += u8::from(size > 0);
    self.unacknowledged = Some(size);
    Ok(())
  }

  fn abort(&mut self) {
    self.wire = None;
    self.socket.close(TcpCloseCommand::Abort);
  }

  fn poll(&mut self) -> io::Result<()> {
    let event = match self.socket.poll_event() {
      | None => "Quiet",
      | Some(TcpConnectionEvent::Received(bytes)) => {
        self.seen.arrived += 1;
        if bytes != [self.seen.arrived] {
          return Err(io::Error::other(format!("message {} was due, but {bytes:?} came", self.seen.arrived)));
        }
        if self.peer_finished {
          self.await_input()?;
        }
        "Received"
      },
      | Some(TcpConnectionEvent::WriteAck) => {
        self.receive_write()?;
        "WriteAck"
      },
      | Some(TcpConnectionEvent::PeerClosed) => "PeerClosed",
      | Some(TcpConnectionEvent::ConfirmedClosed) => "ConfirmedClosed",
      | Some(TcpConnectionEvent::Closed) => "Closed",
      | Some(TcpConnectionEvent::Aborted) => "Aborted",
      | Some(TcpConnectionEvent::ErrorClosed(_)) => "ErrorClosed",
    };
    event.clone_into(&mut self.seen.event);
    Ok(())
  }

  /// The peer reads the write that has just been acknowledged.
  fn receive_write(&mut self) -> io::Result<()> {
    let size = self.unacknowledged.take().ok_or_else(|| io::Error::other("no write waits for the acknowledgement"))?;
    if size == 0 {
      return Ok(());
    }
    let mut payload = [0];
    self.peer()?.read_exact(&mut payload)?;
    self.seen.delivered += 1;
    if payload != [self.seen.delivered] {
      return Err(io::Error::other(format!("payload {} was due, but {payload:?} came", self.seen.delivered)));
    }
    Ok(())
  }

  /// The peer reads how the connection has ended.
  fn look(&mut self) -> io::Result<String> {
    match self.peer()?.read(&mut [0]) {
      | Ok(0) => Ok("Finished".to_owned()),
      | Ok(_) => Err(io::Error::other("the peer reads bytes that have no acknowledgement")),
      | Err(error) if error.kind() == ErrorKind::ConnectionReset => Ok("Reset".to_owned()),
      | Err(error) => Err(error),
    }
  }
}

#[derive(Default)]
struct SocketDriver {
  scene: Option<Scene>,
  log: SharedLog,
}

impl ReplayDriver for SocketDriver {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  /// A mutant changes what the walk expects. The socket gets the call of the rule that it breaks.
  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.log.begin(action) {
      return Ok(());
    }
    if action == "init" {
      self.scene = Some(Scene::new()?);
      return Ok(());
    }
    self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?.act(action)
  }

  fn observe_state(&self) -> Result<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(Compared::observed(scene.seen.clone(), &self.log))
  }
}

impl Driver for SocketDriver {
  type State = Compared<Seen>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<SocketDriver> for Compared<Seen> {
  fn from_driver(driver: &SocketDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays `walks` of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str, walks: (usize, usize)) -> (BTreeSet<String>, Differences) {
  let driver = SocketDriver::default();
  let log = driver.log.clone();
  let played = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("stream_tcp_echo_example_impl/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("stream_tcp_echo {step}"),
        gen_config: RunConfig {
          spec: "../crates/stream/kernel/specs/impl/stream_tcp_echo_example_impl.qnt".to_owned(),
          main: None,
          init: None,
          step: Some(step.to_owned()),
          max_samples: Some(walks.0),
          max_steps: Some(walks.1),
          seed: "0x460".to_owned(),
        },
      };
      run_test(driver, config)
    },
  };
  played.unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  log.into_outcome()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_socket_follows_the_model() {
  let (actions, differences) = replay("step", WALKS);
  assert_eq!(differences, Differences::new(), "the socket leaves the model");
  let every_action = [
    "init",
    "writePayload",
    "writeNothing",
    "closeBoth",
    "confirmedClose",
    "abort",
    "lateClose",
    "lateConfirmedClose",
    "lateAbort",
    "resume",
    "poll",
    "peerSends",
    "peerFinishes",
    "peerResets",
    "peerLooks",
    "rest",
  ];
  assert_eq!(actions, every_action.map(String::from).into());

  let (_, differences) = replay("orderlyStep", WALKS);
  assert_eq!(differences, Differences::new(), "the socket leaves the model when connections close in order");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_socket_rejects_each_mutant() {
  type Fault = (&'static str, &'static [(&'static str, &'static str, &'static str)]);

  // The fields that differ, with the value in the broken model and the value in the socket.
  let faults: [Fault; 12] = [
    ("mutantClosesBeforeWrite", &[("event", "Closed", "WriteAck"), ("delivered", "0", "1")]),
    ("mutantAbortFlushes", &[("event", "WriteAck", "Aborted"), ("delivered", "1", "0")]),
    ("mutantAbortFinishes", &[("noticed", "Finished", "Reset")]),
    ("mutantConfirmsAlone", &[("event", "ConfirmedClosed", "Quiet")]),
    ("mutantForgetsConfirmedClose", &[("event", "PeerClosed", "ConfirmedClosed")]),
    ("mutantWaitsForLostPeer", &[("event", "Quiet", "ConfirmedClosed")]),
    ("mutantWritesAfterClose", &[("event", "Quiet", "RefusedAsClosed"), ("refused", "0", "1")]),
    ("mutantCloseReplacesAbort", &[("event", "Closed", "Aborted")]),
    ("mutantRefusesResetAsClosed", &[("event", "RefusedAsClosed", "RefusedAsReset")]),
    ("mutantLateAbortResets", &[("noticed", "Reset", "Finished")]),
    ("mutantReadsUnasked", &[("event", "Received", "Quiet"), ("arrived", "1", "0")]),
    ("mutantEndsTwice", &[("event", "Closed", "Quiet")]),
  ];
  thread::scope(|scope| {
    for (mutant, fields) in faults {
      scope.spawn(move || {
        let (_, differences) = replay(&format!("{mutant}Step"), MUTANT_WALKS);
        assert_eq!(differences, differences_after(mutant, fields), "`{mutant}` shows another fault");
      });
    }
  });
}
