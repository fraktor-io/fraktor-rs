// SPDX-License-Identifier: Apache-2.0

//! Replay CONFIG_FORCE_ snapshots before and after application fallback (#1018).

use std::collections::{BTreeMap, BTreeSet};

use fraktor_config_kernel::{
  value::{ConfigObject, ConfigValue},
  Config,
};
use fraktor_config_port::{EnvError, EnvProvider};

use crate::mbt_support_test::{extract_states, field_list, field_str, field_str_map, run_mbt, Walks};

const SPEC: &str = "specs/interface/config_force_overrides_contract.qnt";
const APPLICATION: &str = r#"svc.http { max-conns_raw = "10", zone = "east" }"#;

const fn walks(step: &'static str, samples: usize) -> Walks {
  Walks { main: "config_force_overrides_contract", init: "init", step, samples }
}

struct Variables(Vec<(&'static str, &'static str)>);

impl EnvProvider for Variables {
  fn get(&self, name: &str) -> Result<Option<String>, EnvError> {
    Ok(self.0.iter().find(|(key, _)| *key == name).map(|(_, value)| (*value).to_owned()))
  }

  fn names_with_prefix(&self, prefix: &str) -> Result<Vec<String>, EnvError> {
    Ok(self.0.iter().filter(|(key, _)| key.starts_with(prefix)).map(|(key, _)| (*key).to_owned()).collect())
  }
}

fn member<'a>(value: &'a ConfigValue, key: &str) -> &'a ConfigValue {
  let ConfigValue::Object(object) = value else { panic!("expected an object with {key}") };
  object.get(key).unwrap_or_else(|| panic!("missing {key}"))
}

fn variables(state: &ConfigValue) -> Variables {
  let mut pairs = vec![("svc_host", "unprefixed")];
  for binding in field_list(member(state, "env"), "#set") {
    pairs.push(match field_str(binding, "tag") {
      | "Parent" => ("CONFIG_FORCE_svc", "false"),
      | "Limit" => ("CONFIG_FORCE_svc_http_max__conns___raw", "42"),
      | "Host" => ("CONFIG_FORCE_svc_host", "edge"),
      | other => panic!("unexpected binding {other}"),
    });
  }
  pairs.sort_unstable();
  Variables(pairs)
}

type Tree = BTreeMap<String, String>;

fn collect_leaves(object: &ConfigObject, prefix: &str, leaves: &mut Tree) {
  for (key, value) in object.entries() {
    let path = format!("{prefix}{key}");
    match value {
      | ConfigValue::Object(child) if !child.is_empty() => collect_leaves(child, &format!("{path}/"), leaves),
      | ConfigValue::String(text, _) => {
        leaves.insert(path, text.clone());
      },
      | other => panic!("expected a string or nonempty object at {path}, got {other:?}"),
    }
  }
}

#[derive(Debug)]
struct Mismatch {
  step: usize,
  layer: &'static str,
  expected: Tree,
  actual: Tree,
}

fn replay(traces: &[ConfigValue]) -> Result<usize, Mismatch> {
  let application = Config::parse_str(APPLICATION).expect("application");
  let mut seen = BTreeSet::new();
  for trace in traces {
    for (step, snapshot) in extract_states(trace).iter().enumerate() {
      let state = member(snapshot, "state");
      let mut env = variables(state);
      seen.insert(env.0.clone());
      // EnvProvider permits either enumeration order, including a parent after its children.
      for _ in 0..2 {
        let overrides = Config::from_env_overrides(&env).expect("valid environment");
        let merged = overrides.with_fallback(&application);
        for (layer, config) in [("overrides", &overrides), ("merged", &merged)] {
          let expected = field_str_map(state, layer);
          let mut actual = Tree::new();
          collect_leaves(config.root(), "", &mut actual);
          if expected != actual {
            return Err(Mismatch { step, layer, expected, actual });
          }
        }
        env.0.reverse();
      }
    }
  }
  Ok(seen.len())
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn forced_overrides_match_quint() {
  let snapshots =
    run_mbt(SPEC, walks("step", 8), "config_force_overrides_mbt_test::forced_overrides_match_quint", replay)
      .expect("forced overrides and the merged application must follow the contract");
  assert_eq!(snapshots, 8, "expected every subset of the three forced bindings");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn forced_overrides_reject_flat_key() {
  let mismatch = run_mbt(
    SPEC,
    walks("mutantFlatKey", 1),
    "config_force_overrides_mbt_test::forced_overrides_reject_flat_key",
    replay,
  )
  .expect_err("a dotted key must differ from nested objects");
  assert_eq!((mismatch.step, mismatch.layer), (1, "overrides"));
  assert_eq!(mismatch.expected, Tree::from([("svc.http.max-conns_raw".into(), "42".into())]));
  assert_eq!(mismatch.actual, Tree::from([("svc/http/max-conns_raw".into(), "42".into())]));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn forced_overrides_reject_parent_wins() {
  let mismatch = run_mbt(
    SPEC,
    walks("mutantParentWins", 1),
    "config_force_overrides_mbt_test::forced_overrides_reject_parent_wins",
    replay,
  )
  .expect_err("a scalar hiding a forced descendant must diverge");
  assert_eq!((mismatch.step, mismatch.layer), (1, "overrides"));
  assert_eq!(mismatch.expected, Tree::from([("svc".into(), "false".into())]));
  assert_eq!(mismatch.actual, Tree::from([("svc/http/max-conns_raw".into(), "42".into())]));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn forced_overrides_reject_application_wins() {
  let mismatch = run_mbt(
    SPEC,
    walks("mutantApplicationWins", 1),
    "config_force_overrides_mbt_test::forced_overrides_reject_application_wins",
    replay,
  )
  .expect_err("the application's limit must lose to the forced limit");
  assert_eq!((mismatch.step, mismatch.layer), (1, "merged"));
  assert_eq!(mismatch.expected["svc/http/max-conns_raw"], "10");
  assert_eq!(mismatch.actual["svc/http/max-conns_raw"], "42");
}
