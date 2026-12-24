// SPDX-License-Identifier: Apache-2.0

use itf::value::{Record, Value};
use quint_connect::Config;

use super::{ItfStep, StepView};

#[test]
fn extracts_mbt_vars_and_unwraps_quint_options() {
  let mut some_pick = Record::new();
  some_pick.insert("tag".to_owned(), Value::String("Some".to_owned()));
  some_pick.insert("value".to_owned(), Value::Number(7));

  let mut none_pick = Record::new();
  none_pick.insert("tag".to_owned(), Value::String("None".to_owned()));

  let mut picks = Record::new();
  picks.insert("payload".to_owned(), Value::Record(some_pick));
  picks.insert("unused".to_owned(), Value::Record(none_pick));

  let mut rec = Record::new();
  rec.insert("mbt::actionTaken".to_owned(), Value::String("sendFrame".to_owned()));
  rec.insert("mbt::nondetPicks".to_owned(), Value::Record(picks));
  rec.insert("taken".to_owned(), Value::Number(1));

  let step = ItfStep::from_record(rec, &Config::default()).expect("extract mbt step");
  assert_eq!(step.action_taken(), "sendFrame");
  assert_eq!(step.nondet_pick("payload"), Some(&Value::Number(7)));
  assert_eq!(step.nondet_pick("unused"), None);
  let Value::Record(state) = step.into_state() else {
    panic!("expected state record");
  };
  assert_eq!(state.get("taken"), Some(&Value::Number(1)));
  assert!(!state.contains_key("mbt::actionTaken"));
}

#[test]
fn extracts_custom_sum_type_nondet_and_nested_state_path() {
  let mut payload = Record::new();
  payload.insert("name".to_owned(), Value::String("opened".to_owned()));
  payload.insert("count".to_owned(), Value::Number(2));

  let mut sum = Record::new();
  sum.insert("tag".to_owned(), Value::String("Began".to_owned()));
  sum.insert("value".to_owned(), Value::Record(payload));

  let mut shown = Record::new();
  shown.insert("asked".to_owned(), Value::Bool(true));

  let mut rec = Record::new();
  rec.insert("lastAction".to_owned(), Value::Record(sum));
  rec.insert("shown".to_owned(), Value::Record(shown));

  let config = Config { state: &["shown"], nondet: &["lastAction"] };
  let step = ItfStep::from_record(rec, &config).expect("extract sum-type step");
  assert_eq!(step.action_taken(), "Began");
  assert_eq!(step.nondet_pick("name"), Some(&Value::String("opened".to_owned())));
  assert_eq!(step.nondet_pick("count"), Some(&Value::Number(2)));
  let Value::Record(state) = step.into_state() else {
    panic!("expected nested state record");
  };
  assert_eq!(state.get("asked"), Some(&Value::Bool(true)));
}
