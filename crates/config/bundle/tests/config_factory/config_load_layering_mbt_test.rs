// SPDX-License-Identifier: Apache-2.0

//! Replay of `config_factory_load_layering_contract.qnt` against the factory on real files and environment variables.

use std::fs;

use fraktor_config::{ConfigFactory, LoadOptions, ParseOptions};
use fraktor_config_kernel::{value::ConfigValue, Config, ConfigError};
use fraktor_config_port::SourceSyntax;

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

/// The exact files contain HOCON that JSON rejects. The basename files identify both the winner and its fallback.
fn read_file(tree: &Tree, read: &ConfigValue) -> String {
  let options = ParseOptions::new().allow_missing(false);
  let options = match tag(member(read, "syntax")) {
    | "Automatic" => options,
    | "Json" => options.syntax(SourceSyntax::Json),
    | "Conf" => options.syntax(SourceSyntax::Conf),
    | other => panic!("unknown syntax {other}"),
  };
  let name = match tag(member(read, "name")) {
    | "JsonName" => ".json",
    | "ConfName" => "file.conf",
    | "OtherName" => "application",
    | other => panic!("unknown file name {other}"),
  };
  let result = match (name, flag(read, "anySyntax")) {
    | ("application", true) => tree.load(&[], LoadOptions::new().parse_options(options)),
    | (_, true) => ConfigFactory::parse_file_any_syntax_with(tree.path(name), &options),
    | (_, false) => ConfigFactory::parse_file_with(tree.path(name), &options),
  };
  let config = match result {
    | Ok(config) => config,
    | Err(ConfigError::Parse { origin, .. }) if origin.description() == name => return "ExactJson".to_owned(),
    | Err(error) => panic!("unexpected error reading {name} with {options:?}: {error}"),
  };
  let winner = config.get_string("winner").expect("file marker");
  match (winner.as_str(), config.has_path("json").expect("json"), config.has_path("conf").expect("conf")) {
    | (file, false, false) if file == name => "ExactConf",
    | ("json", true, false) => "JsonOnly",
    | ("conf", false, true) => "ConfOnly",
    | ("conf", true, true) => "JsonThenConf",
    | other => panic!("unexpected files for {name} with {options:?}: {other:?}"),
  }
  .to_owned()
}

/// Returns the number of calls that were compared.
fn replay(name: &str, traces: &[ConfigValue]) -> Result<usize, Mismatch> {
  let tree = Tree::new(&format!("replay-{name}"), &[]);
  let files = Tree::new(
    &format!("syntax-{name}"),
    &[
      (".json", "winner = .json"),
      ("file.conf", "winner = file.conf"),
      ("application", "winner = application"),
      ("application.json", r#"{"winner":"json","json":true}"#),
      ("application.conf", "winner = conf, conf = true"),
    ],
  );
  let mut calls = 0;
  for trace in traces {
    for state in list(trace, "states")[1..].iter().map(|state| member(state, "state")) {
      calls += 1;
      let outcome = member(state, "outcome");
      if tag(outcome) == "Parsed" {
        let read = member(outcome, "value");
        let expected = tag(member(read, "selection")).to_owned();
        let actual = read_file(&files, read);
        if expected != actual {
          return Err(Mismatch { opt_in: false, expected, actual });
        }
        continue;
      }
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
    }
  }
  Ok(calls)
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

fn assert_ignored_syntax(mismatch: &Mismatch) {
  let expected = "JsonThenConf".to_owned();
  let actual = "JsonOnly".to_owned();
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
    assert_eq!(replay("cached", &cached("step")), Ok(SAMPLES * MAX_STEPS), "each step makes one factory call");
  });
}

#[test]
fn cached_walks_of_each_mutant_are_rejected() {
  with_forced_base("cached_walks_of_each_mutant_are_rejected", |_| {
    let rejected = |mutant| replay(mutant, &cached(mutant)).expect_err("the walks of a mutant must diverge");
    assert_the_application_completes_a_reference(&rejected("mutantStepResolveAfterMerge"));
    assert_forced_without_the_opt_in(&rejected("mutantStepForceEnvAlways"));
    assert_ignored_syntax(&rejected("mutantStepIgnoreSyntax"));
  });
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn layers_match_quint_spec() {
  with_forced_base("layers_match_quint_spec", |test| {
    assert_eq!(generated("step", test), Ok(SAMPLES * MAX_STEPS), "each step makes one factory call");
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

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn layers_reject_ignored_syntax() {
  with_forced_base("layers_reject_ignored_syntax", |test| {
    let calls = generated("mutantStepIgnoreSyntax", test);
    assert_ignored_syntax(&calls.expect_err("merging HOCON despite an explicit JSON syntax must diverge"));
  });
}
