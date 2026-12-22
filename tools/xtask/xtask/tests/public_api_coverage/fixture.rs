// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use serde_json::{json, Value};
use tempfile::{tempdir, TempDir};

pub const LIB: &str = "crates/demo/src/lib.rs";
pub const LEDGER: &str = "docs/verification/public-api-coverage.tsv";
pub const EVIDENCE: &str = "docs/verification/public-api-evidence.json";
pub const BASELINE: &str = "docs/verification/public-api-baseline.sha256";
pub const SPEC: &str = "crates/demo/specs/counter.qnt";
pub const REPLAY: &str = "crates/demo/tests/counter_mbt_test.rs";
pub const FIXTURE: &str = "crates/demo/tests/counter.json";
pub const PBT: &str = "crates/demo/tests/counter_property_test.rs";
pub const LEAN: &str = "tools/lean/Counter.lean";
pub const BASE_API: &str = "pub fn demo::count() -> u8";

fn repo_root() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("tools/syn-check/Cargo.toml").is_file())
    .expect("repository root containing tools/syn-check/Cargo.toml")
    .to_path_buf()
}

fn xtask_bin() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    if let Some(path) = option_env!("CARGO_BIN_EXE_xtask") {
      return PathBuf::from(path);
    }
    let manifest = repo_root().join("tools/xtask/Cargo.toml");
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "--manifest-path"])
      .arg(&manifest)
      .args(["-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .expect("built xtask CLI")
  })
}

fn pub_api_list_bin() -> &'static Path {
  static BIN: OnceLock<PathBuf> = OnceLock::new();
  BIN.get_or_init(|| {
    let manifest = repo_root().join("tools/syn-check/Cargo.toml");
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "--manifest-path"])
      .arg(&manifest)
      .args(["--bin", "pub_api_list", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .expect("built pub_api_list CLI")
  })
}

pub struct CoverageFixture {
  dir: TempDir,
  pub replays: BTreeMap<String, Value>,
  pub profile: Value,
}

impl CoverageFixture {
  pub fn new() -> Self {
    let dir = tempdir().unwrap();
    let mut replays = BTreeMap::new();
    replays.insert(
      "counter".to_owned(),
      json!({
        "spec": SPEC,
        "source": REPLAY,
        "mode": "fixture",
        "fixture": FIXTURE,
        "generator": "scripts/generate.py",
        "package": "demo",
        "target_crate": "demo",
        "layer": "runtime",
        "target": "counter_mbt_test",
        "test": "replay_counter",
        "job": "check",
        "step": "cargo test",
        "role": "positive",
        "negative_controls": ["counter-mutant"]
      }),
    );
    replays.insert(
      "counter-mutant".to_owned(),
      json!({
        "spec": SPEC,
        "source": REPLAY,
        "mode": "fixture",
        "fixture": FIXTURE,
        "generator": "scripts/generate.py",
        "package": "demo",
        "target_crate": "demo",
        "layer": "runtime",
        "target": "counter_mbt_test",
        "test": "rejects_broken_counter",
        "job": "check",
        "step": "cargo test",
        "role": "negative"
      }),
    );
    let profile = json!({
      "scope": "The public counter observes zero in the initial state.",
      "quint": [format!("{SPEC}#step")],
      "mbt": ["counter"],
      "pbt": [format!("{PBT}#count_stays_bounded")],
      "lean": [format!("{LEAN}#count_eq_zero")]
    });
    let fixture = Self { dir, replays, profile };
    fixture.write("Cargo.toml", "[workspace]\nmembers = [\"crates/demo\"]\nresolver = \"2\"\n");
    fixture.write("crates/demo/Cargo.toml", "[package]\nname = \"demo\"\nversion = \"0.1.0\"\nedition = \"2021\"\n");
    fixture.write(LIB, "pub fn count() -> u8 { 0 }\n");
    fixture.write(LEDGER, &format!("api\tprofile\n{BASE_API}\tcounter\n"));
    fixture.write(BASELINE, "");
    fixture.write(SPEC, "module counter {\n  action step = true\n}\n");
    fixture.write("quint-verify/counter.json", &json!({"spec": SPEC}).to_string());
    fixture.write(FIXTURE, "{}\n");
    fixture.write("scripts/generate.py", "# generator\n");
    fixture.write(
      REPLAY,
      "use demo::count;\n\
       fn traces() { for row in include_str!(\"counter.json\").lines() { assert_eq!(row.len(), count().into()); } }\n\
       #[test]\nfn replay_counter() { traces(); }\n\
       #[test]\nfn rejects_broken_counter() { traces(); }\n",
    );
    fixture.write_replays();
    fixture.write(PBT, "#[test]\nfn count_stays_bounded() { for _ in 0..50 { assert!(demo::count() <= 1); } }\n");
    fixture.write(LEAN, "theorem count_eq_zero : 0 = 0 := rfl\n");
    fixture.write("tools/lean/targets/Counter.json", &json!({"rust_paths": [], "lean_paths": [LEAN]}).to_string());
    fixture.write_profile(fixture.profile.clone());
    fixture
  }

  pub fn root(&self) -> &Path {
    self.dir.path()
  }

  pub fn write(&self, relative: &str, content: &str) {
    let path = self.root().join(relative);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
  }

  pub fn read(&self, relative: &str) -> String {
    fs::read_to_string(self.root().join(relative)).unwrap()
  }

  pub fn write_profile(&self, value: Value) {
    self.write(EVIDENCE, &json!({"counter": value}).to_string());
  }

  pub fn write_replays(&self) {
    for (name, replay) in &self.replays {
      self.write(&format!("mbt-replays/{name}.json"), &replay.to_string());
    }
  }

  pub fn use_quint_connect_replay(&mut self, spec_argument: &str) {
    self.write(
      REPLAY,
      &format!(
        "use demo::count;\n\
         fn run_mbt(spec: &str, other: &str) {{\n\
           quint_connect::runner::run_test(spec, other);\n\
           for row in [0_u8] {{ assert_eq!(row, count()); }}\n\
         }}\n\
         #[test]\nfn replay_counter() {{ run_mbt({spec_argument}, \"crates/demo/specs/other.qnt\"); }}\n\
         #[test]\nfn rejects_broken_counter() {{ run_mbt({spec_argument}, \"\"); }}\n"
      ),
    );
    for replay in self.replays.values_mut() {
      let map = replay.as_object_mut().unwrap();
      map.insert("mode".to_owned(), json!("quint-connect"));
      map.remove("fixture");
    }
    self.write_replays();
  }

  pub fn use_named_config_replay(&mut self, path: &str) {
    self.use_quint_connect_replay("\"unused\"");
    self.write(
      REPLAY,
      &format!(
        "use demo::count;\n\
         const SPEC: &str = \"{path}\";\n\
         fn play() {{\n\
           let config = named_mbt_config(SPEC, \"specs/counter.qnt\", \"seed\");\n\
           quint_connect::runner::run_test(driver, config);\n\
           for row in [0_u8] {{ assert_eq!(row, count()); }}\n\
         }}\n\
         #[test]\nfn replay_counter() {{ play(); }}\n\
         #[test]\nfn rejects_broken_counter() {{ play(); }}\n"
      ),
    );
  }

  pub fn run_gate(&self, extra_args: &[&str]) -> Output {
    Command::new(xtask_bin())
      .arg("public-api-coverage")
      .arg("--root")
      .arg(self.root())
      .args(extra_args)
      .env("FRAKTOR_PUB_API_LIST_BIN", pub_api_list_bin())
      .output()
      .unwrap()
  }

  pub fn assert_passes(&self) -> String {
    let out = self.run_gate(&[]);
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(out.status.code(), Some(0), "stdout:\n{stdout}\nstderr:\n{stderr}");
    stdout
  }

  pub fn assert_rejected(&self, messages: &[&str]) {
    let out = self.run_gate(&[]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "expected exit 1\nstdout:\n{stdout}\nstderr:\n{stderr}");
    for message in messages {
      assert!(stderr.contains(message), "missing `{message}` in stderr:\n{stderr}");
    }
  }
}
