// SPDX-License-Identifier: Apache-2.0

//! Replays `specs/interface/edge_frame_stream_contract.qnt` on `EdgeFrameDecoder`.

use std::{
  collections::VecDeque,
  env, fs, iter,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use fraktor_edge_domain::EdgeProfile;
use fraktor_edge_kernel::wire::EdgeFrameDecoder;
use fraktor_edge_port::EdgeLinkError;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::{
  model_value::{check, integer_pick},
  replay::{agreed_actions, assert_every_divergence, Divergence, LoggedDriver, SharedLog, SAMPLES, SEED, STEPS},
};

const SPEC: &str = "specs/interface/edge_frame_stream_contract.qnt";
const DATA: u8 = 4;
const UNKNOWN_KIND: u8 = 0xff;

/// Fields of the spec's state that the public API shows.
#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  taken: i64,
  last_seq: i64,
  last_size: i64,
  last_outcome: String,
}

/// Decoder of one link, and the bytes that have not arrived yet.
struct StreamDriver {
  decoder: EdgeFrameDecoder,
  in_flight: VecDeque<u8>,
  sent: u32,
  taken: i64,
  last_seq: u32,
  last_size: usize,
  last_outcome: &'static str,
}

impl StreamDriver {
  fn new() -> Self {
    Self {
      decoder: EdgeFrameDecoder::new(EdgeProfile::constrained()),
      in_flight: VecDeque::new(),
      sent: 0,
      taken: 0,
      last_seq: 0,
      last_size: 0,
      last_outcome: "none",
    }
  }

  /// Writes a frame by hand, because the codec refuses to encode an invalid one.
  fn send(&mut self, kind: u8, payload_len: u16) {
    self.sent += 1;
    self.in_flight.push_back(kind);
    self.in_flight.extend(self.sent.to_be_bytes());
    self.in_flight.extend(payload_len.to_be_bytes());
    self.in_flight.extend(iter::repeat_n(0xab, payload_len.into()));
  }

  fn take_next(&mut self) -> Result<&'static str> {
    match self.decoder.next_frame() {
      | Ok(Some(frame)) => {
        self.taken += 1;
        self.last_seq = frame.seq();
        self.last_size = frame.payload().len();
        check(frame.payload().iter().all(|byte| *byte == 0xab), "a payload holds no byte of a header")?;
        Ok("frame")
      },
      | Ok(None) => Ok("waiting"),
      | Err(EdgeLinkError::FrameTooLarge) => Ok("tooLarge"),
      | Err(EdgeLinkError::MalformedFrame) => Ok("malformed"),
      | Err(error) => Err(error.into()),
    }
  }
}

impl ReplayDriver for StreamDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.last_outcome = "none";
    match step.action_taken() {
      | init if init.starts_with("init") => *self = Self::new(),
      | "sendFrame" => self.send(DATA, integer_pick(step, "payload")?),
      | "sendUnknownKind" => self.send(UNKNOWN_KIND, 1),
      | "arrive" => {
        let count = usize::from(integer_pick(step, "count")?).min(self.in_flight.len());
        let bytes: Vec<u8> = self.in_flight.drain(..count).collect();
        self.decoder.push(&bytes);
      },
      | "takeNext" => self.last_outcome = self.take_next()?,
      | other => return check(false, &format!("the driver does not know the action `{other}`")),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Observed {
      taken: self.taken,
      last_seq: self.last_seq.into(),
      last_size: self.last_size.try_into()?,
      last_outcome: self.last_outcome.to_owned(),
    })
  }
}

impl Driver for StreamDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<StreamDriver> for Observed {
  fn from_driver(driver: &StreamDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays the walks that start with the action `init` of the spec under `mode`.
fn replay_in_mode(init: &str, mode: ReplayMode) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::over_every_walk(StreamDriver::new(), &log);
  let outcome = match mode {
    | ReplayMode::Cache => {
      let entry_id = format!("edge_frame_stream/{init}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry_id, driver)
    },
    | ReplayMode::Live => {
      let config = Config {
        test_name: format!("edge_frame_stream {init}"),
        gen_config: RunConfig {
          spec: SPEC.to_string(),
          main: None,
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

/// Replays the walks that start with the action `init` of the spec using `FRAKTOR_MBT_MODE`.
fn replay(init: &str) -> (Result<()>, SharedLog) {
  replay_in_mode(init, ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"))
}

fn verify_all_mutants(mode: ReplayMode) {
  // One side takes a frame, and the other one waits or refuses it.
  const TAKEN: &[&str] = &["lastOutcome", "lastSeq", "lastSize", "taken"];
  // The same, but the frame before it had the same size.
  const TAKEN_AT_SAME_SIZE: &[&str] = &["lastOutcome", "lastSeq", "taken"];
  // Neither side takes a frame, but one waits and the other one refuses.
  const ANSWERED: &[&str] = &["lastOutcome"];
  // Both sides take a frame, but not the same one.
  const OTHER_FRAME: &[&str] = &["lastSeq"];

  let expected: [(&str, &[&[&str]]); 6] = [
    // The decoder refuses the header. The model waits for the payload, or takes it once it is whole.
    // No earlier frame has that size.
    ("initWaitsForOversizedPayload", &[ANSWERED, TAKEN]),
    // The decoder waits for the payload that the model takes.
    ("initTakesCutOffPayload", &[TAKEN, TAKEN_AT_SAME_SIZE]),
    // The decoder refuses the header. The model waits for the payload, or takes it once it is whole.
    ("initSkipsUnknownKind", &[ANSWERED, TAKEN, TAKEN_AT_SAME_SIZE]),
    // The model refuses the header. The decoder waits for the payload, or takes it once it is whole.
    // No earlier frame has that size.
    ("initRefusesLargestPayload", &[ANSWERED, TAKEN]),
    // Both take a frame, and the model has skipped one.
    ("initLosesFrameAfterFrame", &[OTHER_FRAME]),
    // The decoder waits. The model counts a header too many, so it refuses or takes the next frame
    // too early.
    ("initKeepsHeaderOfTakenFrame", &[ANSWERED, TAKEN, TAKEN_AT_SAME_SIZE]),
  ];
  for (mutant, allowed) in expected {
    let (outcome, log) = replay_in_mode(mutant, mode);
    let allowed: Vec<_> = allowed.iter().map(|fields| Divergence::new("takeNext", fields)).collect();
    assert_every_divergence(mutant, outcome, log, &allowed);
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn edge_frame_stream_matches_quint_spec() {
  let (outcome, log) = replay("init");
  let expected = ["arrive", "init", "sendFrame", "sendUnknownKind", "takeNext"];
  assert_eq!(agreed_actions(outcome, log), expected.map(str::to_owned).into());
}

/// Every walk below breaks one rule of the byte stream. Each walk that disagrees must first do so at
/// `takeNext`, in one of the ways that the broken rule can show.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn edge_frame_stream_rejects_each_mutant() {
  verify_all_mutants(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn edge_frame_stream_cached_itf_positive_negative_and_tamper_checks() {
  // 1. Positive cached ITF replay agrees on all 5 actions with zero `quint` spawn.
  let (outcome, log) = replay_in_mode("init", ReplayMode::Cache);
  let expected = ["arrive", "init", "sendFrame", "sendUnknownKind", "takeNext"];
  assert_eq!(agreed_actions(outcome, log), expected.map(str::to_owned).into());

  // 2. All 6 negative controls catch the exact expected divergences in cached mode.
  verify_all_mutants(ReplayMode::Cache);

  // 3. Tampering either `.qnt` or cached `.itf.json` is caught before replay.
  static COUNTER: AtomicU64 = AtomicU64::new(0);
  let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
  let tmp_root = env::temp_dir().join(format!("fraktor-edge-itf-tamper-{}-{seq}", process::id()));
  let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(3).expect("repository root").to_path_buf();
  let copy_rel = |rel: &str| {
    let dst = tmp_root.join(rel);
    if let Some(parent) = dst.parent() {
      fs::create_dir_all(parent).expect("create parent dirs");
    }
    fs::copy(repo_root.join(rel), &dst).expect("copy file");
    dst
  };
  let _manifest = copy_rel("itf-cache/manifests/edge_frame_stream.json");
  let qnt_copy = copy_rel("crates/edge/kernel/specs/interface/edge_frame_stream_contract.qnt");
  let trace_copy = copy_rel("itf-cache/traces/edge_frame_stream/init.itf.json");

  let run_cached = |root: &PathBuf| {
    let log = SharedLog::default();
    let driver = LoggedDriver::over_every_walk(StreamDriver::new(), &log);
    ItfRunner::replay_entry_in(root, "edge_frame_stream/init", driver)
  };
  run_cached(&tmp_root).expect("untampered temp copy verifies and replays");

  // Tamper `.qnt` -> QNT_DRIFT.
  let original_qnt = fs::read_to_string(&qnt_copy).expect("read copied qnt");
  fs::write(&qnt_copy, original_qnt.replace("MAX_PAYLOAD = 2048", "MAX_PAYLOAD = 2049")).expect("tamper qnt");
  let qnt_err = run_cached(&tmp_root).expect_err("tampered .qnt must fail");
  assert!(qnt_err.to_string().contains("[QNT_DRIFT]"), "{qnt_err}");
  fs::write(&qnt_copy, original_qnt).expect("restore qnt");

  // Tamper `.itf.json` -> TRACE_TAMPER.
  let original_trace = fs::read_to_string(&trace_copy).expect("read copied trace");
  fs::write(&trace_copy, format!("{original_trace} ")).expect("tamper trace");
  let trace_err = run_cached(&tmp_root).expect_err("tampered .itf.json must fail");
  assert!(trace_err.to_string().contains("[TRACE_TAMPER]"), "{trace_err}");

  drop(fs::remove_dir_all(&tmp_root));
}
