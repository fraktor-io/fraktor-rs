// SPDX-License-Identifier: Apache-2.0

//! Quint MBT replay of `config_factory_load_layering_contract.qnt` against `ConfigFactory::load_with` on real files and
//! real environment variables (#1023).
//!
//! Each step of a walk is one load. The text of a setting is the name of its layer.

use std::fs;

use fraktor_config::LoadOptions;
use fraktor_config_kernel::{value::ConfigValue, Config, ConfigError};

use crate::{
  mbt_support_test::{cached, list, member, run_mbt, MAX_STEPS, SAMPLES},
  with_environment, Tree,
};

const SPEC: &str = "specs/interface/config_factory_load_layering_contract.qnt";

/// The first load whose outcome differs.
#[derive(Debug, PartialEq, Eq)]
struct Mismatch {
  opt_in: bool,
  expected: String,
  actual: String,
}

fn tag(value: &ConfigValue) -> &str {
  let ConfigValue::String(tag, _) = member(value, "tag") else { panic!("no tag in {value:?}") };
  tag
}

fn flag(value: &ConfigValue, key: &str) -> bool {
  let ConfigValue::Bool(flag, _) = member(value, key) else { panic!("`{key}` is no flag in {value:?}") };
  *flag
}

fn text_of(document: &ConfigValue, layer: &str) -> String {
  let copy = match tag(member(document, "copy")) {
    | "NoCopy" => String::new(),
    | "OwnCopy" => format!("copy = {layer}\n"),
    | "ReadsBase" => "copy = ${base}\n".to_owned(),
    | other => panic!("unknown copy `{other}`"),
  };
  if flag(document, "base") {
    copy + &format!("base = {layer}\n")
  } else {
    copy
  }
}

fn expected_outcome(state: &ConfigValue) -> String {
  let outcome = member(state, "outcome");
  if tag(outcome) != "Loaded" {
    return tag(outcome).to_owned();
  }
  let setting = |key| {
    let value = member(member(outcome, "value"), key);
    if tag(value) == "NoValue" {
      "-"
    } else {
      tag(member(value, "value"))
    }
  };
  format!("base = {}, copy = {}", setting("base"), setting("copy"))
}

fn actual_outcome(result: Result<Config, ConfigError>) -> String {
  match result {
    | Ok(config) => {
      let setting = |key| match config.get_string(key) {
        | Err(ConfigError::Missing { .. }) => "-".to_owned(),
        | value => value.expect("a text"),
      };
      format!("base = {}, copy = {}", setting("base"), setting("copy"))
    },
    | Err(ConfigError::UnresolvedSubstitution { origin, .. }) if origin.description().starts_with("reference.conf") => {
      "ReferenceIncomplete".to_owned()
    },
    | Err(ConfigError::UnresolvedSubstitution { .. }) => "ApplicationIncomplete".to_owned(),
    | Err(error) => panic!("no step of the spec gives {error}"),
  }
}

/// Returns the number of loads that were compared.
fn replay(name: &str, traces: &[ConfigValue]) -> Result<usize, Mismatch> {
  let tree = Tree::new(&format!("replay-{name}"), &[]);
  let mut loads = 0;
  for trace in traces {
    for state in list(trace, "states")[1..].iter().map(|state| member(state, "state")) {
      fs::write(tree.path("application.conf"), text_of(member(state, "application"), "Application")).expect("a file");
      let references =
        [("first", "First"), ("second", "Second")].map(|(key, layer)| text_of(member(state, key), layer));
      let opt_in = flag(state, "optIn");
      let options = LoadOptions::new().override_with_env_vars(opt_in);
      let result = tree.load(&references.each_ref().map(String::as_str), options);
      let (expected, actual) = (expected_outcome(state), actual_outcome(result));
      if expected != actual {
        return Err(Mismatch { opt_in, expected, actual });
      }
      loads += 1;
    }
  }
  Ok(loads)
}

fn assert_the_application_completes_a_reference(mismatch: &Mismatch) {
  let expected = "base = Application, copy = Application".to_owned();
  assert_eq!(*mismatch, Mismatch { opt_in: false, expected, actual: "ReferenceIncomplete".to_owned() });
}

fn assert_forced_without_the_opt_in(mismatch: &Mismatch) {
  let expected = "base = Forced, copy = Forced".to_owned();
  let actual = "base = Application, copy = Application".to_owned();
  assert_eq!(*mismatch, Mismatch { opt_in: false, expected, actual });
}

/// Runs `body` in a process that has the forced variable of the spec.
fn with_forced_base(test: &str, body: impl FnOnce(&str)) {
  let test = format!("config_load_layering_mbt_test::{test}");
  with_environment(&test, &[("CONFIG_FORCE_base", "Forced")], || body(&test));
}

/// Replays the walks that `quint` generates, or the cached ones in the CI job without `quint`.
fn generated(step: &str, test: &str) -> Result<usize, Mismatch> {
  run_mbt(SPEC, step, test, |traces| replay(step, traces))
}

#[test]
fn cached_walks_match() {
  with_forced_base("cached_walks_match", |_| {
    assert_eq!(replay("cached", &cached("step")), Ok(SAMPLES * MAX_STEPS), "each step of a walk is one load");
  });
}

#[test]
fn cached_walks_of_each_mutant_are_rejected() {
  with_forced_base("cached_walks_of_each_mutant_are_rejected", |_| {
    let rejected = |mutant| replay(mutant, &cached(mutant)).expect_err("the walks of a mutant must diverge");
    assert_the_application_completes_a_reference(&rejected("mutantStepResolveAfterMerge"));
    assert_forced_without_the_opt_in(&rejected("mutantStepForceEnvAlways"));
  });
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn layers_match_quint_spec() {
  with_forced_base("layers_match_quint_spec", |test| {
    assert_eq!(generated("step", test), Ok(SAMPLES * MAX_STEPS), "each step of a walk is one load");
  });
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn layers_reject_resolving_after_the_merge() {
  with_forced_base("layers_reject_resolving_after_the_merge", |test| {
    let loads = generated("mutantStepResolveAfterMerge", test);
    assert_the_application_completes_a_reference(&loads.expect_err("an incomplete reference must diverge"));
  });
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn layers_reject_forcing_without_the_opt_in() {
  with_forced_base("layers_reject_forcing_without_the_opt_in", |test| {
    let loads = generated("mutantStepForceEnvAlways", test);
    assert_forced_without_the_opt_in(&loads.expect_err("a forced value without the opt-in must diverge"));
  });
}
