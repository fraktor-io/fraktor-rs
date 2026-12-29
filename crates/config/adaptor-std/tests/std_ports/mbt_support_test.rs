// SPDX-License-Identifier: Apache-2.0

//! Loads the walks of a spec of this crate: from `quint`, or from `itf-cache/` when `FRAKTOR_MBT_MODE` is `cache`.
//!
//! The config family does not depend on `fraktor-testkit-itf`, so this is a small loader of its own, as
//! `fraktor-config-kernel` has one.

use std::{
  env,
  fs::{self, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
  process::{self, Command},
};

use fraktor_config_kernel::value::ConfigValue;

const CRATE: &str = "crates/config/adaptor-std";
const SEED: &str = "0x2879";
const MAX_STEPS: usize = 8;
pub(crate) const SAMPLES: usize = 40;

/// The walks of the module `main` of a spec that one test replays. They begin with the action `init`.
pub(crate) struct Walks {
  pub(crate) main: &'static str,
  pub(crate) step: &'static str,
}

/// Passes the walks of the spec at `spec`, relative to this crate, to `replay`.
pub(crate) fn run_mbt<R>(spec: &str, walks: &Walks, test: &str, replay: impl FnOnce(&[ConfigValue]) -> R) -> R {
  match env::var("FRAKTOR_MBT_MODE").as_deref() {
    | Ok("cache") => {
      let traces = cached(walks);
      record_evidence(spec, test, traces.iter().map(|trace| list(trace, "states").len()).sum());
      replay(&traces)
    },
    | Ok("live" | "") | Err(env::VarError::NotPresent) => replay(&live(spec, walks)),
    | other => panic!("FRAKTOR_MBT_MODE is `live` or `cache`, not {other:?}"),
  }
}

/// The committed walks, which need no `quint`.
pub(crate) fn cached(walks: &Walks) -> Vec<ConfigValue> {
  let name = if walks.step == "step" { "init" } else { walks.step };
  let bundle = parse(&repository().join(format!("itf-cache/traces/{}/{name}.itf.json", walks.main)));
  list(&bundle, "traces").to_vec()
}

pub(crate) fn member<'a>(value: &'a ConfigValue, key: &str) -> &'a ConfigValue {
  let ConfigValue::Object(object) = value else { panic!("expected an object with `{key}`, got {value:?}") };
  object.get(key).unwrap_or_else(|| panic!("no `{key}` in {value:?}"))
}

pub(crate) fn list<'a>(value: &'a ConfigValue, key: &str) -> &'a [ConfigValue] {
  let ConfigValue::List(items, _) = member(value, key) else { panic!("`{key}` is not a list in {value:?}") };
  items
}

fn parse(path: &Path) -> ConfigValue {
  let text = fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
  ConfigValue::parse_str(&text).unwrap_or_else(|error| panic!("{}: {error:?}", path.display()))
}

fn repository() -> PathBuf {
  env::var_os("FRAKTOR_REPO_ROOT")
    .filter(|root| !root.is_empty())
    .map_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.."), PathBuf::from)
}

fn live(spec: &str, walks: &Walks) -> Vec<ConfigValue> {
  let Walks { main, step } = walks;
  let directory = env::temp_dir().join(format!("fraktor-config-sandbox-walks-{}-{step}", process::id()));
  fs::create_dir_all(&directory).expect("create the directory of the walks");
  let local = repository().join("node_modules/.bin/quint");
  let quint = if local.exists() { local } else { PathBuf::from("quint") };
  let output = Command::new(quint)
    .current_dir(repository())
    .args(["run", "--mbt", "--init=init"])
    .args([format!("--main={main}"), format!("--step={step}"), format!("--seed={SEED}")])
    .args([format!("--max-samples={SAMPLES}"), format!("--n-traces={SAMPLES}"), format!("--max-steps={MAX_STEPS}")])
    .arg(format!("--out-itf={}", directory.join("walk_{seq}.itf.json").display()))
    .arg(format!("{CRATE}/{spec}"))
    .output()
    .expect("start quint");
  assert!(output.status.success(), "quint run failed: {output:?}");
  let mut paths: Vec<_> =
    fs::read_dir(&directory).expect("list the walks").map(|entry| entry.expect("a walk").path()).collect();
  paths.sort();
  let traces = paths.iter().map(|path| parse(path)).collect();
  fs::remove_dir_all(&directory).expect("remove the directory of the walks");
  traces
}

/// Writes the line that `xtask mbt-trace-evidence` reads. A live run gets it from the `quint` of the CI job.
fn record_evidence(spec: &str, test: &str, steps: usize) {
  let Some(path) = env::var_os("FRAKTOR_MBT_TRACE_EVIDENCE").filter(|path| !path.is_empty()) else { return };
  let test = env::var("FRAKTOR_MBT_TEST_NAME").ok().filter(|name| !name.is_empty()).unwrap_or_else(|| test.to_owned());
  let line = format!(
    "{{\"spec\":\"{CRATE}/{spec}\",\"test\":\"{test}\",\"steps\":{steps},\"exit_code\":0,\"mode\":\"quint-connect\"}}\n"
  );
  let mut file = OpenOptions::new().create(true).append(true).open(path).expect("open the evidence");
  file.write_all(line.as_bytes()).expect("write the evidence");
}
