// SPDX-License-Identifier: Apache-2.0

//! Gateway or hub whose listener can fail, with the devices that connect to it and the errors that it logs.
//!
//! The tasks of the gateway run on the thread of the test and on a clock that stands still, so time passes only when
//! a test lets it. While the clock stands still, no test may wait without a turn for the gateway: Tokio would move the
//! clock on. The actors run on the threads of their dispatcher, so a test must wait for what they do.

use std::{
  collections::VecDeque,
  io::{self, ErrorKind, Read, Write},
  net::{SocketAddr, TcpListener, TcpStream},
  os::fd::{AsRawFd, RawFd},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::LoggingSettings, ActorSystem},
    logging::{Error, LogEvent, LogLevel, LoggerSpec, LoggersSetup},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Identify, PoisonPill, Props,
  },
  event::EventClass,
  message::Message,
  timing::timeout::Timeout,
};
use fraktor_edge_adaptor_tokio::{
  hub::{EdgeDeviceId, TokioEdgeHub},
  TokioEdgeGateway,
};
use fraktor_edge_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use fraktor_edge_kernel::wire::EdgeWireCodec;
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeCodecPort,
};
use tokio::{
  net::TcpListener as TokioListener,
  runtime::Handle,
  sync::mpsc::{error::TryRecvError, unbounded_channel, UnboundedReceiver, UnboundedSender},
  task::yield_now,
  time::{advance, pause, resume},
};

use crate::{
  accept_faults::{AcceptFaults, Fault, Tries},
  fixtures::{end_system, MessageCollector},
  test_time::{dilated, within_deadline},
};

const PROFILE: EdgeProfile = EdgeProfile::constrained();
/// Turns that the gateway gets to do all that it can do without more time.
const TURNS: usize = 300;

/// Which actor owns the listener.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Owner {
  Gateway,
  Hub,
}

/// Error that the gateway has logged.
#[derive(Clone, Debug)]
pub(crate) struct Report {
  pub(crate) source: String,
  pub(crate) message: String,
  /// Error number of the operating system in the cause.
  pub(crate) number: Option<i32>,
}

/// Asks the [`ReportCollector`] to mark the end of the reports that came before.
struct EndOfReports;

/// Forwards each report, and `None` for [`EndOfReports`].
struct ReportCollector(UnboundedSender<Option<Report>>);

impl Actor for ReportCollector {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(error) = message.downcast_ref::<Error>() {
      let number = error.with_cause_ref(io::Error::raw_os_error).ok().flatten().flatten();
      let message = error.message().unwrap_or_default().to_string();
      let report = Report { source: error.log_source().to_owned(), message, number };
      // A test that has ended no longer listens.
      drop(self.0.send(Some(report)));
    } else if message.downcast_ref::<EndOfReports>().is_some() {
      drop(self.0.send(None));
    }
    Ok(())
  }
}

/// What the gateway has done since the last time that a test asked.
#[derive(Clone, Debug)]
pub(crate) struct Outcome {
  pub(crate) tries: Tries,
  pub(crate) reports: Vec<Report>,
}

pub(crate) struct AcceptScene {
  system: ActorSystem,
  owner: ActorRef,
  pub(crate) address: SocketAddr,
  socket: RawFd,
  faults: AcceptFaults,
  collector: ActorRef,
  reports: UnboundedReceiver<Option<Report>>,
  /// Devices that have yet to greet, in the order in which they connected.
  silent: VecDeque<TcpStream>,
  greeted: Vec<TcpStream>,
  /// Whether the clock stands still.
  stands_still: bool,
}

impl AcceptScene {
  /// Starts `owner` on a free port, and stops the clock.
  pub(crate) async fn start(owner: Owner) -> Self {
    let mut scene = Self::start_on(owner, TcpListener::bind("127.0.0.1:0").expect("bind"));
    // The owner answers this once it has started the task that accepts.
    let started = scene.owner.ask_with_timeout(Identify::new(()), Timeout::new(dilated(Duration::from_secs(10)))).await;
    assert!(started.is_ok(), "the owner of the listener starts");
    pause();
    scene.stands_still = true;
    scene.settle().await;
    scene
  }

  /// Starts `owner` on `listener`. The clock goes on.
  pub(crate) fn start_on(owner: Owner, listener: TcpListener) -> Self {
    listener.set_nonblocking(true).expect("a socket of the runtime does not block");
    let (address, socket) = (listener.local_addr().expect("address"), listener.as_raw_fd());
    let faults = AcceptFaults::watch(address);
    let listener = TokioListener::from_std(listener).expect("a listener of the runtime");
    let setup = ActorSystemSetup::empty()
      // The event stream still has the errors that nobody prints.
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
      .and(LoggingSettings::defaults().with_log_level(LogLevel::Error).with_stdout_log_level(LogLevel::Off))
      .with_setup(TokioRuntimeSetup::current());
    let mut system = ActorSystem::create_with_setup("accept-failure", setup).expect("the system starts");
    let (sender, reports) = unbounded_channel();
    let collector = system.actor_of(Props::new(move || ReportCollector(sender.clone())));
    system.event_stream().subscribe(Some(collector.clone()), EventClass::of::<Error>());
    let (receiver, _messages) = MessageCollector::spawn(&mut system);
    let (executor, policy) = (Handle::current(), EdgeOfflinePolicy::DropNewest);
    let props = match owner {
      | Owner::Gateway => TokioEdgeGateway::new(listener, executor, PROFILE, policy, receiver).into_props(),
      | Owner::Hub => TokioEdgeHub::new(executor, PROFILE, policy, receiver)
        .with_tcp_listener(listener)
        .with_authenticator(|_| EdgeDeviceId::new("device"))
        .into_props(),
    };
    let owner = system.actor_of(props);
    Self {
      system,
      owner,
      address,
      socket,
      faults,
      collector,
      reports,
      silent: VecDeque::new(),
      greeted: Vec::new(),
      stands_still: false,
    }
  }

  /// Gives the gateway the turns to do all that it can do without more time.
  pub(crate) async fn settle(&self) {
    for _ in 0..TURNS {
      yield_now().await;
    }
  }

  pub(crate) fn set_fault(&self, fault: Option<Fault>) {
    self.faults.set(fault);
  }

  /// Connects a device, which does not greet yet.
  pub(crate) async fn connect(&mut self) {
    let device = TcpStream::connect(self.address).expect("connect");
    self.await_waiting_device();
    self.silent.push_back(device);
    self.settle().await;
  }

  /// Blocks until the listener has a connection to hand over. The gateway has no turn meanwhile.
  fn await_waiting_device(&self) {
    let mut waiting = libc::pollfd { fd: self.socket, events: libc::POLLIN, revents: 0 };
    let millis = dilated(Duration::from_secs(10)).as_millis().try_into().expect("a short time");
    // SAFETY: the pointer is valid for the one entry, and the gateway keeps the socket open.
    let ready = unsafe { libc::poll(&raw mut waiting, 1, millis) };
    assert_eq!(ready, 1, "the connection arrives: {}", io::Error::last_os_error());
    // The operating system may hand over an earlier connection. This one is there at once on Linux, and a moment
    // later on macOS.
    thread::sleep(dilated(Duration::from_millis(1)));
  }

  /// Lets the device that connected first greet, and waits for the answer of the gateway.
  pub(crate) async fn greet(&mut self) {
    let mut device = self.silent.pop_front().expect("a device that has yet to greet");
    let mut greeting = Vec::new();
    let frame = EdgeFrame::new(1, EdgeFrameKind::Handshake, vec![0, 8, 0, 8]);
    EdgeWireCodec::new(PROFILE).encode(&frame, &mut greeting).expect("a frame within the limits");
    device.write_all(&greeting).expect("write");
    device.set_nonblocking(true).expect("a device that does not block");
    until("the answer to a greeting", || match device.read(&mut [0; 64]) {
      | Ok(count) => {
        assert_ne!(count, 0, "the gateway accepts the device");
        true
      },
      | Err(error) if error.kind() == ErrorKind::WouldBlock => false,
      | Err(error) => panic!("the gateway accepts the device: {error}"),
    })
    .await;
    self.greeted.push(device);
    self.settle().await;
  }

  /// Moves the clock on.
  pub(crate) async fn pass(&self, time: Duration) {
    advance(time).await;
    self.settle().await;
  }

  /// Stops the actor that owns the listener.
  pub(crate) async fn stop_owner(&mut self) {
    self.owner.tell(PoisonPill, self.owner.no_sender());
    until("the end of the gateway", || self.owner.is_terminated()).await;
    self.settle().await;
  }

  pub(crate) fn is_running(&self) -> bool {
    !self.owner.is_terminated()
  }

  /// Returns what the gateway has done since the last time, up to this call.
  ///
  /// The gateway puts a report into the mailbox of the collector before its task gives the thread back. So the
  /// collector has handled the reports of all tries so far once it answers a message that this thread sends now.
  pub(crate) async fn outcome(&mut self) -> Outcome {
    let tries = self.faults.take_tries();
    self.collector.tell(EndOfReports, self.collector.no_sender());
    let mut reports = Vec::new();
    until("the reports so far", || loop {
      match self.reports.try_recv() {
        | Ok(Some(report)) => reports.push(report),
        | Ok(None) => return true,
        | Err(TryRecvError::Empty) => return false,
        | Err(TryRecvError::Disconnected) => panic!("the collector runs"),
      }
    })
    .await;
    Outcome { tries, reports }
  }

  /// Waits for the next report on a clock that goes on.
  pub(crate) async fn next_report(&mut self) -> Report {
    within_deadline("a report of the failure", self.reports.recv()).await.flatten().expect("the collector runs")
  }

  pub(crate) async fn shutdown(self) {
    if self.stands_still {
      resume();
    }
    drop((self.silent, self.greeted));
    end_system(&self.system).await;
  }
}

/// Gives the gateway turns until `is_done`. The clock of the test may stand still, so the limit is real time.
async fn until(what: &str, mut is_done: impl FnMut() -> bool) {
  let start = Instant::now();
  while !is_done() {
    assert!(start.elapsed() < dilated(Duration::from_secs(10)), "timed out waiting for {what}");
    yield_now().await;
  }
}
