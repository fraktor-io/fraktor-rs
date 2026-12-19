// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use serde_json::Value;
use tempfile::tempdir;
use wasm32_check_domain::{verdict, Mode, Package, Role};

// The CI workflow replay package and xtask both run this test.
fn cli() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .unwrap()
  })
}

/// A change to the workspace the CLI reads, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// A host adaptor is reached through another workspace package, not directly.
  IndirectHost,
  /// A feature named `std` stands where the dependency on a host adaptor was, so the graph reaches
  /// none, as in `fraktor-examples`.
  StdFeatureOnly,
  /// The package name carries one more word, `-bench`, than its role's shape.
  ExtraWord,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

fn write(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

/// A workspace of the given members, each a library at `<name>/` with `manifest` after its
/// `[package]` table and `lib`, and the repository's toolchain.
fn workspace(root: &Path, members: &[(&str, &str, &str)]) {
  let names: Vec<_> = members.iter().map(|(name, ..)| format!("\"{name}\"")).collect();
  write(root, "Cargo.toml", &format!("[workspace]\nmembers = [{}]\nresolver = \"2\"\n", names.join(", ")));
  let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
  let toolchain = manifest.ancestors().map(|dir| dir.join("rust-toolchain.toml")).find(|file| file.is_file()).unwrap();
  fs::copy(toolchain, root.join("rust-toolchain.toml")).unwrap();
  for (name, manifest, lib) in members {
    let manifest = format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n{manifest}");
    write(root, &format!("{name}/Cargo.toml"), &manifest);
    write(root, &format!("{name}/src/lib.rs"), lib);
  }
  let lock = Command::new(env!("CARGO")).args(["generate-lockfile", "--offline"]).current_dir(root).output().unwrap();
  assert!(lock.status.success(), "{}", String::from_utf8_lossy(&lock.stderr));
}

fn run_cli(root: &Path, args: &[&str]) -> Output {
  Command::new(cli()).arg("wasm32-check").args(args).current_dir(root).output().unwrap()
}

fn role(name: &str) -> Option<Role> {
  match name {
    | "layer" => Some(Role::Layer),
    | "adaptor" => Some(Role::Adaptor),
    | "host-adaptor" => Some(Role::HostAdaptor),
    | "testkit" => Some(Role::Testkit),
    | "bundle" => Some(Role::Bundle),
    | _ => None,
  }
}

fn facts(state: &Value) -> Package {
  let current = &state["current"];
  let mode = if current["mode"] == "default" { Mode::Default } else { Mode::NoDefault };
  let reaches_host = current["reachesHost"].as_bool().unwrap();
  Package { role: role(current["role"].as_str().unwrap()), mode, reaches_host }
}

/// A package name of the role's shape.
fn package_name(role: &str) -> &'static str {
  match role {
    | "layer" => "fraktor-probe-kernel",
    | "adaptor" => "fraktor-probe-adaptor-zstd",
    | "host-adaptor" => "fraktor-probe-adaptor-std",
    | "testkit" => "fraktor-probe-testkit",
    | "bundle" => "fraktor-probe",
    | _ => "fraktor-probe-kernel-bench",
  }
}

const HOST: &str = "fraktor-host-adaptor-tokio";
const RELAY: &str = "fraktor-relay-kernel";

fn dependency(name: &str) -> String {
  format!("[dependencies]\n{name} = {{ path = \"../{name}\" }}\n")
}

/// Builds a workspace holding the package of one trace state, a host adaptor and a layer that
/// depends on it, and returns the code `--plan` prints for the package's mode.
fn observe(state: &Value, mutant: Mutant, root: &Path) -> String {
  let current = &state["current"];
  let mut name = package_name(current["role"].as_str().unwrap()).to_string();
  if mutant == Mutant::ExtraWord && !name.ends_with("-bench") {
    name.push_str("-bench");
  }
  let manifest = match (current["reachesHost"].as_bool().unwrap(), mutant) {
    | (true, Mutant::StdFeatureOnly) => "[features]\ndefault = [\"std\"]\nstd = []\n".to_string(),
    | (true, _) => dependency(HOST),
    | (false, Mutant::IndirectHost) => dependency(RELAY),
    | (false, _) => String::new(),
  };
  let (host, relay) = (String::new(), dependency(HOST));
  workspace(root, &[(&name, &manifest, "#![no_std]\n"), (HOST, &host, "\n"), (RELAY, &relay, "#![no_std]\n")]);
  let output = run_cli(root, &["--plan"]);
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  let mode = if current["mode"] == "default" { "default" } else { "--no-default-features" };
  let head = format!("{name} {mode}: ");
  let line = stdout.lines().chain(stderr.lines()).find_map(|line| line.strip_prefix(head.as_str()));
  let line = line.unwrap_or_else(|| panic!("exit {:?}: {stdout}{stderr}", output.status.code()));
  line.strip_prefix("excluded ").unwrap_or(line).split(' ').next().unwrap().to_string()
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/wasm32_check.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 24);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let expected = state["result"].as_str().unwrap();
    let domain = verdict(facts(state)).code();
    if domain != expected {
      let (expected, actual) = (expected.to_string(), domain.to_string());
      return Err(Divergence { step, action, field: "domain", expected, actual });
    }
    let root = tempdir().unwrap();
    let actual = observe(state, mutant, root.path());
    if actual != expected {
      return Err(Divergence { step, action, field: "verdict", expected: expected.to_string(), actual });
    }
  }
  Ok(())
}

#[test]
fn replays_wasm32_check_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn indirect_host_diverges() {
  let divergence = Divergence {
    step:     5,
    action:   "step",
    field:    "verdict",
    expected: "check".to_string(),
    actual:   "host-bundle".to_string(),
  };
  assert_eq!(replay(Mutant::IndirectHost), Err(divergence));
}

#[test]
fn std_feature_only_diverges() {
  let divergence = Divergence {
    step:     1,
    action:   "step",
    field:    "verdict",
    expected: "host-bundle".to_string(),
    actual:   "check".to_string(),
  };
  assert_eq!(replay(Mutant::StdFeatureOnly), Err(divergence));
}

#[test]
fn extra_word_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "verdict",
    expected: "check".to_string(),
    actual:   "unclassified".to_string(),
  };
  assert_eq!(replay(Mutant::ExtraWord), Err(divergence));
}

/// A package without a role fails the gate before any package is compiled, and is named.
#[test]
fn unclassified_package_fails_before_compiling() {
  let root = tempdir().unwrap();
  workspace(root.path(), &[("fraktor-probe-kernel", "", "#![no_std]\n"), ("fraktor-probe-bench", "", "#![no_std]\n")]);
  let output = run_cli(root.path(), &[]);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  let named: Vec<_> = stderr.lines().filter(|line| line.ends_with(": unclassified")).collect();
  assert_eq!(
    named,
    ["fraktor-probe-bench --no-default-features: unclassified", "fraktor-probe-bench default: unclassified"],
    "{stderr}"
  );
  assert!(!stderr.contains("Checking fraktor-probe"), "compiled before failing: {stderr}");
}

/// An import that only a Unix host has fails a package that must check, and only that package is
/// named. The same package compiles for the host, so only the wasm32 target rejects it.
#[test]
fn host_only_import_fails_the_gate_and_names_the_package() {
  let root = tempdir().unwrap();
  workspace(root.path(), &[
    ("fraktor-probe-kernel", "", "pub use std::os::unix::ffi::OsStrExt;\n"),
    ("fraktor-probe-port", "", "#![no_std]\n"),
  ]);
  let host = Command::new(env!("CARGO"))
    .args(["check", "--offline", "-p", "fraktor-probe-kernel"])
    .current_dir(root.path())
    .output()
    .unwrap();
  assert!(host.status.success(), "the host build fails too: {}", String::from_utf8_lossy(&host.stderr));
  let output = run_cli(root.path(), &[]);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  let named: Vec<_> =
    stderr.lines().filter(|line| line.ends_with(": does not compile for wasm32-unknown-unknown")).collect();
  assert_eq!(
    named,
    [
      "fraktor-probe-kernel --no-default-features: does not compile for wasm32-unknown-unknown",
      "fraktor-probe-kernel default: does not compile for wasm32-unknown-unknown",
    ],
    "{stderr}"
  );
}

/// A bundle's default mode follows its dependencies, not its feature names: a `std` feature that
/// brings in only layers, as in `fraktor-examples`, checks, and an unconditional host adaptor, as
/// in `fraktor-stream`, excludes the default mode while the bundle still checks without it.
#[test]
fn bundle_default_follows_its_dependencies() {
  let root = tempdir().unwrap();
  let std_layer = format!("{}[features]\ndefault = [\"std\"]\nstd = [\"dep:{RELAY}\"]\n", optional(RELAY));
  workspace(root.path(), &[
    ("fraktor-examples", &std_layer, "#![no_std]\n"),
    ("fraktor-stream", &dependency(HOST), "#![no_std]\n"),
    (HOST, "", "\n"),
    (RELAY, "", "#![no_std]\n"),
  ]);
  let output = run_cli(root.path(), &["--plan"]);
  let stdout = String::from_utf8_lossy(&output.stdout);
  assert_eq!(output.status.code(), Some(0), "{}", String::from_utf8_lossy(&output.stderr));
  let bundles: Vec<_> = stdout
    .lines()
    .filter(|line| line.starts_with("fraktor-examples ") || line.starts_with("fraktor-stream "))
    .collect();
  assert_eq!(bundles, [
    "fraktor-examples --no-default-features: check",
    "fraktor-examples default: check",
    "fraktor-stream --no-default-features: check",
    "fraktor-stream default: excluded host-bundle",
  ]);
}

fn optional(name: &str) -> String {
  format!("[dependencies]\n{name} = {{ path = \"../{name}\", optional = true }}\n")
}
