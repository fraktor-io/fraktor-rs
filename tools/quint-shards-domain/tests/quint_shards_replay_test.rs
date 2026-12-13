//! Replays the traces of `specs/quint_shards.qnt` (written by
//! scripts/quint_run_fixtures.py) against the domain model (#2620). Each step
//! is checked with the rule the real stage uses: the detector's plan
//! (`checks_all` and the given split) and its shards to leave out (`empty_shards`), each
//! shard job's recomputed plan and its check (`agrees`), the specs it runs,
//! and the gate. The mutant traces come from broken copies of the spec, and the
//! replay must reject each of them.

use std::collections::BTreeMap;

use quint_shards_domain::domain::{agrees, empty_shards, ChangeFacts};

type State = BTreeMap<String, String>;

#[derive(Clone, Debug, PartialEq)]
struct Plan {
  every: bool,
  split: Vec<u8>,
}

fn field<'a>(state: &'a State, name: &str) -> &'a str {
  state.get(name).unwrap_or_else(|| panic!("the trace has no field {name}"))
}

fn flag(text: &str) -> bool {
  match text {
    | "0" => false,
    | "1" => true,
    | _ => panic!("not a flag: {text}"),
  }
}

fn numbers(text: &str) -> Vec<u8> {
  if text == "-" {
    return Vec::new();
  }
  text.split(',').map(|item| item.parse().unwrap_or_else(|_| panic!("not a number: {item}"))).collect()
}

fn plan_of(text: &str) -> Plan {
  let (every, split) = text.split_once(';').unwrap_or_else(|| panic!("not a plan: {text}"));
  Plan { every: flag(every), split: numbers(split) }
}

/// The detector's plan for a run that checks every spec or not: the given split, as it is.
fn planned(split: &[u8], every: bool) -> Plan {
  Plan { every, split: split.to_vec() }
}

fn selected_flags(state: &State) -> Vec<bool> {
  let selected = numbers(field(state, "selected"));
  (0..numbers(field(state, "split")).len() as u8).map(|spec| selected.contains(&spec)).collect()
}

/// The arguments of `shard(k, sameBase, received, plan)`.
fn shard_arguments(action: &str) -> (usize, bool, bool) {
  let inner = action.strip_prefix("shard(").unwrap_or_else(|| panic!("not a shard step: {action}"));
  let parts: Vec<&str> = inner.splitn(4, ',').map(str::trim).collect();
  (parts[0].parse().expect("the shard number"), parts[1] == "true", parts[2] == "true")
}

fn check_detect(before: &State, after: &State) -> Result<(), String> {
  let facts = ChangeFacts { registry: flag(field(before, "registry")), workflow: flag(field(before, "workflow")) };
  let every = facts.checks_all();
  let split = numbers(field(before, "split"));
  let published = plan_of(field(after, "published"));
  if published != planned(&split, every) {
    return Err(format!("the detector published {published:?}, the rules plan {:?}", planned(&split, every)));
  }
  let mask = if flag(field(before, "fetched")) && !every {
    let empty = empty_shards(&split, &selected_flags(before));
    (0..7u8).filter(|shard| empty[*shard as usize]).collect()
  } else {
    Vec::new()
  };
  let traced = numbers(field(after, "mask"));
  if traced != mask {
    return Err(format!("the detector left out shards {traced:?}, the rules leave out {mask:?}"));
  }
  Ok(())
}

fn check_shard(action: &str, before: &State, after: &State) -> Result<(), String> {
  let (shard, same_base, received) = shard_arguments(action);
  let facts = ChangeFacts { registry: flag(field(before, "registry")), workflow: flag(field(before, "workflow")) };
  let split = numbers(field(before, "split"));
  let mine = planned(&split, facts.checks_all() == same_base);
  let seen: Vec<&str> = field(after, "seen").split(';').collect();
  let offered = Plan { every: flag(seen[2]), split: numbers(seen[3]) };
  let traced_mine = Plan { every: flag(seen[4]), split: numbers(seen[5]) };
  if traced_mine != mine {
    return Err(format!("shard {shard} recomputed {traced_mine:?}, the rules give {mine:?}"));
  }
  let accepted = received && agrees(offered.every, &offered.split, mine.every, &mine.split);
  let left_out = numbers(field(before, "mask")).contains(&(shard as u8));
  let status = if !accepted {
    "rejected"
  } else if left_out {
    "skipped"
  } else {
    "ran"
  };
  let jobs: Vec<&str> = field(after, "jobs").split(',').collect();
  if jobs[shard] != status {
    return Err(format!("shard {shard} ended {}, the rules end it {status}", jobs[shard]));
  }
  let selected = selected_flags(before);
  let mut verified = numbers(field(before, "verified"));
  if status == "ran" {
    for (spec, count) in verified.iter_mut().enumerate() {
      if mine.split[spec] as usize == shard && (mine.every || selected[spec]) {
        *count += 1;
      }
    }
  }
  if numbers(field(after, "verified")) != verified {
    return Err(format!("shard {shard} checked {}, the rules check {verified:?}", field(after, "verified")));
  }
  Ok(())
}

fn check_finish(before: &State, after: &State) -> Result<(), String> {
  let rejected = field(before, "jobs").split(',').any(|job| job == "rejected");
  let gate = if rejected { "failure" } else { "success" };
  if field(after, "gate") != gate {
    return Err(format!("the gate ended {}, the rules end it {gate}", field(after, "gate")));
  }
  Ok(())
}

fn replay(fixture: &str) -> Result<usize, String> {
  let mut steps = 0;
  for (run, states) in parse(fixture) {
    for pair in states.windows(2) {
      let (before, after) = (&pair[0], &pair[1]);
      let action = field(after, "action");
      let checked = if action == "detect" {
        check_detect(before, after)
      } else if action.starts_with("shard(") {
        check_shard(action, before, after)
      } else if action == "finish" {
        check_finish(before, after)
      } else {
        Err(format!("unknown step {action}"))
      };
      checked.map_err(|error| format!("{run}, after {action}: {error}"))?;
      steps += 1;
    }
  }
  Ok(steps)
}

/// The fixture is `{"run":[{"field":"text",...},...],...}` with text values only. A
/// field is named by its module path, and the state keeps the last part.
fn parse(fixture: &str) -> Vec<(String, Vec<State>)> {
  let mut reader = Reader { text: fixture.as_bytes(), at: 0 };
  let mut runs = Vec::new();
  reader.expect(b'{');
  while !reader.next_is(b'}') {
    let run = reader.string();
    reader.expect(b':');
    reader.expect(b'[');
    let mut states = Vec::new();
    while !reader.next_is(b']') {
      reader.expect(b'{');
      let mut state = State::new();
      while !reader.next_is(b'}') {
        let key = reader.string();
        reader.expect(b':');
        // A variable of the instance is written `module::...::name`.
        let name = key.rsplit("::").next().unwrap_or(&key).to_string();
        state.insert(name, reader.string());
        reader.comma();
      }
      reader.expect(b'}');
      states.push(state);
      reader.comma();
    }
    reader.expect(b']');
    runs.push((run, states));
    reader.comma();
  }
  runs
}

struct Reader<'a> {
  text: &'a [u8],
  at:   usize,
}

impl Reader<'_> {
  fn skip_space(&mut self) {
    while self.at < self.text.len() && self.text[self.at].is_ascii_whitespace() {
      self.at += 1;
    }
  }

  fn next_is(&mut self, byte: u8) -> bool {
    self.skip_space();
    self.text.get(self.at) == Some(&byte)
  }

  fn expect(&mut self, byte: u8) {
    assert!(self.next_is(byte), "expected {} at byte {}", byte as char, self.at);
    self.at += 1;
  }

  fn comma(&mut self) {
    if self.next_is(b',') {
      self.at += 1;
    }
  }

  fn string(&mut self) -> String {
    self.expect(b'"');
    let start = self.at;
    while self.text[self.at] != b'"' {
      assert!(self.text[self.at] != b'\\', "escapes are not written in this fixture");
      self.at += 1;
    }
    let value = std::str::from_utf8(&self.text[start..self.at]).expect("UTF-8").to_string();
    self.at += 1;
    value
  }
}

#[test]
fn quint_shards_replay() {
  let steps = replay(include_str!("quint_shards_traces.json")).unwrap_or_else(|error| panic!("{error}"));
  assert!(steps >= 72, "the eight runs have nine steps each, replayed {steps}");
}

#[test]
fn quint_shards_replay_rejects_the_accepts_unreceived_plan_mutant() {
  let error =
    replay(include_str!("quint_shards_accepts_unreceived_plan_traces.json")).expect_err("the mutant must be rejected");
  assert_eq!(error, "lostPlanTest, after shard(3, true, false, whole): shard 3 ended ran, the rules end it rejected");
}

#[test]
fn quint_shards_replay_rejects_the_accepts_any_split_mutant() {
  let error =
    replay(include_str!("quint_shards_accepts_any_split_traces.json")).expect_err("the mutant must be rejected");
  assert_eq!(
    error,
    "alteredPlanTest, after shard(2, true, true, { every: true, split: given.set(2, 3) }): shard 2 ended ran, the rules \
     end it rejected"
  );
}

#[test]
fn quint_shards_replay_rejects_the_leaves_out_when_all_mutant() {
  let error =
    replay(include_str!("quint_shards_leaves_out_when_all_traces.json")).expect_err("the mutant must be rejected");
  assert_eq!(error, "everyTest, after detect: the detector left out shards [0, 1, 2, 3, 4, 5], the rules leave out []");
}

#[test]
fn quint_shards_replay_rejects_the_publishes_without_every_mutant() {
  let error =
    replay(include_str!("quint_shards_publishes_without_every_traces.json")).expect_err("the mutant must be rejected");
  assert_eq!(
    error,
    "everyTest, after detect: the detector published Plan { every: false, split: [0, 1, 2, 3, 4, 5, 6] }, the rules \
     plan Plan { every: true, split: [0, 1, 2, 3, 4, 5, 6] }"
  );
}
