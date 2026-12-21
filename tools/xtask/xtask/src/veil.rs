// SPDX-License-Identifier: Apache-2.0
//! `xtask veil check|hourly|run`: the Veil checks of the specs that `quint-verify/<spec>.json`
//! registers with a `veil` entry (#1353). `check` reads the entries and the proof files under
//! `tools/lean-veil/`; `hourly` decides whether a workflow run is the hourly Veil run of `main`;
//! `run` validates the registrations and Lean toolchain, then runs `quint verify --backend veil`
//! (and `--proofs` without `--trust-smt` when a proof file is registered).
//! The decisions are `veil_domain::verdict` and `veil_domain::hourly`.
use std::{
  collections::BTreeSet,
  env,
  fs::{self, OpenOptions},
  io::{ErrorKind, Write},
  process::{self, Command},
};

use serde_json::Value;
use veil_domain::{hourly, main_ref, name, spec_path, trigger, verdict, Entry, Run, Verdict};

const REGISTRY: &str = "quint-verify/";
const PROOF_DIR: &str = "tools/lean-veil/";
const TOOLCHAIN_FILE: &str = "tools/lean-veil/lean-toolchain";
const QUINT_BIN: &str = "node_modules/.bin/quint";
const QUINT_LEAN_DIR_DEFAULT: &str = "node_modules/@informalsystems/quint/dist/src/lean";
const RESERVED: &str = "invariant";

/// One `veil` entry.
struct Registration {
  file:       String,
  spec:       String,
  main:       String,
  invariant:  String,
  proof:      Option<String>,
  invariants: Vec<String>,
  verdict:    Verdict,
}

/// Tracked and untracked-but-not-ignored files, as `md-links` reads the tree. A listed path that
/// is gone from the working tree is skipped; any other path stays, a dangling symlink among them,
/// so reading it fails `check` instead of skipping a registration (#1353).
fn tree() -> Result<BTreeSet<String>, String> {
  let output = Command::new("git")
    .args(["ls-files", "-z", "--cached", "--others", "--exclude-standard"])
    .output()
    .map_err(|e| format!("git ls-files: {e}"))?;
  if !output.status.success() {
    return Err(format!("git ls-files: {}", String::from_utf8_lossy(&output.stderr)));
  }
  let listed = String::from_utf8(output.stdout).map_err(|e| format!("git ls-files: {e}"))?;
  let mut files = BTreeSet::new();
  for path in listed.split('\0').filter(|p| !p.is_empty()) {
    match fs::symlink_metadata(path) {
      | Ok(_) => {
        files.insert(path.to_string());
      },
      | Err(e) if e.kind() == ErrorKind::NotFound => {},
      | Err(e) => return Err(format!("{path}: {e}")),
    }
  }
  Ok(files)
}

/// A `.lean` file directly under `tools/lean-veil/`.
fn in_dir(path: &str) -> bool {
  path
    .strip_prefix(PROOF_DIR)
    .and_then(|name| name.strip_suffix(".lean"))
    .is_some_and(|stem| !stem.is_empty() && !stem.contains('/') && !stem.starts_with('.'))
}

/// Every value the entry gives Quint is a name, and the spec a spec path, so none reads as an
/// option.
fn names(doc: &Value, invariants: &[String]) -> bool {
  let text = |key: &str| doc[key].as_str().unwrap_or_default().as_bytes();
  spec_path(text("spec"))
    && name(text("main"))
    && name(text("invariant"))
    && invariants.iter().all(|invariant| name(invariant.as_bytes()))
}

fn registration(file: &str, doc: &Value, tree: &BTreeSet<String>) -> Result<Registration, String> {
  let veil = &doc["veil"];
  let malformed = || format!("{file}: `veil` is not an object of an optional `proof` and `invariants`");
  let fields = veil.as_object().ok_or_else(malformed)?;
  if fields.keys().any(|key| !matches!(key.as_str(), "proof" | "invariants")) {
    return Err(malformed());
  }
  let proof = match fields.get("proof") {
    | None => None,
    | Some(path) => Some(path.as_str().ok_or_else(malformed)?.to_string()),
  };
  let invariants = match fields.get("invariants") {
    | None => vec![],
    | Some(list) => list
      .as_array()
      .ok_or_else(malformed)?
      .iter()
      .map(|name| name.as_str().map(str::to_string).ok_or_else(malformed))
      .collect::<Result<_, _>>()?,
  };
  let path = proof.as_deref().unwrap_or_default();
  let entry = Entry {
    names:      names(doc, &invariants),
    proof:      proof.is_some(),
    invariants: !invariants.is_empty(),
    in_dir:     proof.is_some() && in_dir(path),
    tracked:    proof.is_some() && tree.contains(path),
    reserved:   invariants.iter().any(|name| name == RESERVED),
  };
  Ok(Registration {
    file: file.to_string(),
    spec: doc["spec"].as_str().unwrap_or_default().to_string(),
    main: doc["main"].as_str().unwrap_or_default().to_string(),
    invariant: doc["invariant"].as_str().unwrap_or_default().to_string(),
    proof,
    invariants,
    verdict: verdict(entry),
  })
}

/// The `veil` entries of the registry, and the proof files no entry names.
fn read() -> Result<(Vec<Registration>, Vec<String>), String> {
  let tree = tree()?;
  let mut registrations = vec![];
  let registry = |p: &&String| p.strip_prefix(REGISTRY).is_some_and(|n| n.ends_with(".json") && !n.contains('/'));
  for file in tree.iter().filter(registry) {
    let raw = fs::read_to_string(file).map_err(|e| format!("{file}: {e}"))?;
    let doc: Value = serde_json::from_str(&raw).map_err(|e| format!("{file}: {e}"))?;
    if doc.get("veil").is_some() {
      registrations.push(registration(file, &doc, &tree)?);
    }
  }
  let named: BTreeSet<_> = registrations.iter().filter_map(|r| r.proof.as_deref()).collect();
  let unregistered = tree.iter().filter(|p| in_dir(p) && !named.contains(p.as_str())).cloned().collect();
  Ok((registrations, unregistered))
}

/// Prints each entry's verdict and each unregistered proof file; whether all are checked.
fn report(registrations: &[Registration], unregistered: &[String]) -> bool {
  for r in registrations {
    if r.verdict.checked() {
      println!("{}: {}", r.file, r.verdict.code());
    } else {
      eprintln!("{}: {}", r.file, r.verdict.code());
    }
  }
  for path in unregistered {
    eprintln!("{path}: unregistered");
  }
  registrations.iter().all(|r| r.verdict.checked()) && unregistered.is_empty()
}

/// Writes `veil=<bool>` to `GITHUB_OUTPUT`: whether this run, read from the exact `GITHUB_REF` and
/// `GITHUB_EVENT_NAME`, is the hourly Veil run of `main`.
fn hourly_output() -> Result<(), String> {
  let var = |name: &str| env::var(name).map_err(|e| format!("{name}: {e}"));
  let (git_ref, event) = (var("GITHUB_REF")?, var("GITHUB_EVENT_NAME")?);
  let run = Run { main: main_ref(git_ref.as_bytes()), trigger: trigger(event.as_bytes()) };
  let line = format!("veil={}\n", hourly(run));
  let path = var("GITHUB_OUTPUT")?;
  let mut output = OpenOptions::new().append(true).create(true).open(&path).map_err(|e| format!("{path}: {e}"))?;
  output.write_all(line.as_bytes()).map_err(|e| format!("{path}: {e}"))?;
  print!("{line}");
  Ok(())
}

/// Reads Quint's required Lean toolchain from `$QUINT_LEAN_DIR/lean-toolchain` or the installed
/// `@informalsystems/quint` package.
fn expected_toolchain() -> Result<String, String> {
  let dir = env::var("QUINT_LEAN_DIR").ok().filter(|v| !v.is_empty()).unwrap_or_else(|| QUINT_LEAN_DIR_DEFAULT.into());
  let path = format!("{}/lean-toolchain", dir.trim_end_matches('/'));
  let raw = fs::read_to_string(&path).map_err(|e| format!("veil: cannot read Quint toolchain {path}: {e}"))?;
  let trimmed = raw.trim().to_string();
  if trimmed.is_empty() {
    return Err(format!("veil: Quint toolchain {path} is empty"));
  }
  Ok(trimmed)
}

/// Extracts the Lean release number (e.g. `4.35.0`) from a `lean-toolchain` string.
fn lean_version(toolchain: &str) -> Result<&str, String> {
  let suffix = toolchain.rsplit_once(':').map_or(toolchain, |(_, v)| v);
  let version = suffix.strip_prefix('v').unwrap_or(suffix);
  if version.is_empty() {
    return Err(format!("veil: cannot parse Lean version from toolchain `{toolchain}`"));
  }
  Ok(version)
}

/// Rejects any Lean toolchain pin or active `lake` version other than Quint's required toolchain.
fn check_toolchain() -> Result<(), String> {
  let expected = expected_toolchain()?;
  let actual_raw =
    fs::read_to_string(TOOLCHAIN_FILE).map_err(|e| format!("veil: cannot read {TOOLCHAIN_FILE}: {e}"))?;
  let actual = actual_raw.trim();
  if actual != expected {
    return Err(format!("veil: {TOOLCHAIN_FILE} is `{actual}`, expected Quint's `{expected}` (#1353)"));
  }
  let version = lean_version(&expected)?;
  let output = Command::new("lake")
    .arg("--version")
    .current_dir(PROOF_DIR)
    .output()
    .map_err(|e| format!("veil: failed to run `lake --version` in {PROOF_DIR}: {e}"))?;
  if !output.status.success() {
    return Err(format!("veil: `lake --version` failed: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }
  let stdout = String::from_utf8_lossy(&output.stdout);
  let marker = format!("(Lean version {version})");
  if !stdout.contains(&marker) {
    return Err(format!(
      "veil: active lake reports `{}`, expected Lean version `{version}` from Quint's `{expected}` (#1353)",
      stdout.trim()
    ));
  }
  Ok(())
}

fn invoke_quint(args: &[&str]) -> Result<(), String> {
  let status =
    Command::new(QUINT_BIN).args(args).status().map_err(|e| format!("veil: failed to run {QUINT_BIN}: {e}"))?;
  if !status.success() {
    return Err(format!("veil: {QUINT_BIN} {} failed with {status}", args.join(" ")));
  }
  Ok(())
}

/// Validates registrations and the Lean toolchain, then runs Veil model checking and (when a proof
/// file is registered) Lean kernel proof checking without `--trust-smt`.
fn run_registrations() -> Result<(), String> {
  let (registrations, unregistered) = read()?;
  if !report(&registrations, &unregistered) {
    return Err("veil: fix the entries and proof files above (#1353)".into());
  }
  check_toolchain()?;
  for r in &registrations {
    invoke_quint(&["verify", &r.spec, "--backend", "veil", "--main", &r.main, "--invariant", &r.invariant])?;
    if r.verdict == Verdict::Prove {
      let proof = r.proof.as_deref().ok_or_else(|| format!("{}: missing proof path", r.file))?;
      let mut args = vec!["verify", &r.spec, "--backend", "veil", "--main", &r.main, "--invariants"];
      args.extend(r.invariants.iter().map(String::as_str));
      args.extend(["--proofs", proof]);
      invoke_quint(&args)?;
    }
  }
  Ok(())
}

pub(super) fn execute(args: &[String]) {
  let result = match args {
    | [mode] if mode == "check" => read().and_then(|(registrations, unregistered)| {
      if !report(&registrations, &unregistered) {
        return Err("veil: fix the entries and proof files above (#1353)".into());
      }
      Ok(())
    }),
    | [mode] if mode == "hourly" => hourly_output(),
    | [mode] if mode == "run" => run_registrations(),
    | _ => Err("expected veil check|hourly|run".into()),
  };
  if let Err(e) = result {
    eprintln!("{e}");
    process::exit(1);
  }
}
