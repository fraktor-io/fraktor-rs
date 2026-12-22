// SPDX-License-Identifier: Apache-2.0

//! Replays `specs/edge_frame_stream.qnt` on `EdgeFrameDecoder`.

use std::{collections::VecDeque, iter};

use fraktor_edge_domain::EdgeProfile;
use fraktor_edge_kernel::wire::EdgeFrameDecoder;
use fraktor_edge_port::EdgeLinkError;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::{
  model_value::{check, integer_pick},
  replay::{agreed_actions, first_divergence, Divergence, LoggedDriver, SharedLog, SAMPLES, SEED, STEPS},
};

const SPEC: &str = "specs/edge_frame_stream.qnt";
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

impl Driver for StreamDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    self.last_outcome = "none";
    match step.action_taken.as_str() {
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
}

impl State<StreamDriver> for Observed {
  fn from_driver(driver: &StreamDriver) -> Result<Self> {
    Ok(Self {
      taken: driver.taken,
      last_seq: driver.last_seq.into(),
      last_size: driver.last_size.try_into()?,
      last_outcome: driver.last_outcome.to_owned(),
    })
  }
}

/// Replays the walks that start with the action `init` of the spec.
fn replay(init: &str) -> (Result<()>, SharedLog) {
  let log = SharedLog::default();
  let driver = LoggedDriver::new(StreamDriver::new(), &log);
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
  (run_test(driver, config), log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn edge_frame_stream_matches_quint_spec() {
  let (outcome, log) = replay("init");
  let expected = ["arrive", "init", "sendFrame", "sendUnknownKind", "takeNext"];
  assert_eq!(agreed_actions(outcome, log), expected.map(str::to_owned).into());
}

/// Every walk below breaks one rule of the byte stream, and the replay must stop at `takeNext` on
/// the fields that the rule is about.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn edge_frame_stream_rejects_each_mutant() {
  let expected: [(&str, &[&str]); 6] = [
    ("initWaitsForOversizedPayload", &["lastOutcome"]),
    ("initTakesCutOffPayload", &["lastOutcome", "lastSeq", "lastSize", "taken"]),
    ("initSkipsUnknownKind", &["lastOutcome", "lastSeq", "lastSize", "taken"]),
    ("initRefusesLargestPayload", &["lastOutcome"]),
    ("initLosesFrameAfterFrame", &["lastSeq"]),
    ("initKeepsHeaderOfTakenFrame", &["lastOutcome", "lastSeq", "lastSize", "taken"]),
  ];
  for (mutant, fields) in expected {
    let (outcome, log) = replay(mutant);
    assert_eq!(first_divergence(mutant, outcome, log), Divergence::new("takeNext", fields), "`{mutant}`");
  }
}
