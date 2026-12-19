// SPDX-License-Identifier: Apache-2.0
//! `xtask wasm run|reports|deps|chrome`: the CI runs of the browser Wasm prototype and of the #751
//! registration replay (#1718). `run` approves a built module and runs it in Node and in headless
//! Chrome, then checks the reports as `reports` does. The Chrome is the pinned Chrome for Testing
//! build installed into `CHROME_FOR_TESTING` as `chrome` installs it, or else the binary `CHROME`
//! names. `reports` reads the Node report and the headless Chrome report and decides with
//! `wasm_reports_domain::verdict` whether they agree. `deps` lists the directories of the rlibs a
//! cargo build wrote for one target, read from its `--message-format=json` output, for the
//! `-L dependency=` flags of `tools/wasm-registration/replay.sh`. `chrome` installs the pinned
//! Chrome for Testing build for the runner into a directory and prints its binary, after checking
//! the zip's SHA-256 against the digest pinned in `chrome-pin-domain`.
use std::{
  env,
  fs::{self, OpenOptions},
  io::{ErrorKind, Write},
  path::Path,
  process::{self, Command, Stdio},
};

use chrome_pin_domain::{binary_verified, platform, verified, Arch, Os, Platform};
use serde_json::Value;
use sha2::{Digest, Sha256};
use wasm_deps_domain::{first, listed, outcome, Outcome};
use wasm_reports_domain::{same_counts, verdict, Generation, Pair, Report, Verdict};

/// What the CLI reads from one runtime's report.
struct Read {
  facts:       Report,
  version:     String,
  artifact:    Option<String>,
  generations: Option<Vec<Generation>>,
  /// Why the report cannot pass on its own, for the log: the runner's `error`, or what is missing.
  error:       Option<String>,
}

fn sha256(value: &Value) -> Option<String> {
  let text = value.as_str()?;
  let hex = text.len() == 64 && text.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
  hex.then(|| text.to_string())
}

fn generations(value: &Value) -> Option<Vec<Generation>> {
  let list = value.as_array().filter(|list| !list.is_empty())?;
  list.iter().map(|g| Some(Generation { pongs: g["pongs"].as_u64()?, ticks: g["ticks"].as_u64()? })).collect()
}

/// The facts of a report; a field that is missing or of another type makes it incomplete, never 0.
fn read(doc: &Value, version_key: &str) -> Read {
  let ok = doc["ok"].as_bool();
  let artifact = sha256(&doc["artifactSha256"]);
  let timers = doc["openTimers"].as_u64();
  let pumps = doc["pendingPumps"].as_u64();
  let generations = generations(&doc["generations"]);
  let complete = ok.is_some() && artifact.is_some() && timers.is_some() && pumps.is_some() && generations.is_some();
  let facts = Report {
    complete,
    ok: complete && ok == Some(true),
    timers_closed: complete && timers == Some(0),
    pumps_drained: complete && pumps == Some(0),
  };
  let version = doc[version_key].as_str().unwrap_or("unknown").to_string();
  let error = match (doc["error"].as_str(), complete) {
    | (Some(error), _) => Some(error.to_string()),
    | (None, false) if doc.is_null() => Some("the runner printed no JSON report".to_string()),
    | (None, false) => Some("a field the check reads is missing or of another type".to_string()),
    | (None, true) => None,
  };
  Read { facts, version, artifact, generations, error }
}

fn load(path: &str, version_key: &str) -> Result<Read, String> {
  let raw = fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
  let doc = serde_json::from_str(raw.trim()).unwrap_or(Value::Null);
  Ok(read(&doc, version_key))
}

/// The browser report, or `None` when Chrome did not run and left no report file.
fn load_browser(path: &str) -> Result<Option<Read>, String> {
  match fs::metadata(path) {
    | Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
    | _ => load(path, "browser").map(Some),
  }
}

fn decide(node: &Read, browser: Option<&Read>) -> Verdict {
  let same = |a: &Option<_>, b: &Option<_>| a.is_some() && a == b;
  let unread = Report { complete: false, ok: false, timers_closed: false, pumps_drained: false };
  let pair = match browser {
    | None => Pair {
      node:          node.facts,
      browser_run:   false,
      browser:       unread,
      same_artifact: false,
      same_counts:   false,
    },
    | Some(browser) => Pair {
      node:          node.facts,
      browser_run:   true,
      browser:       browser.facts,
      same_artifact: same(&node.artifact, &browser.artifact),
      same_counts:   match (&node.generations, &browser.generations) {
        | (Some(n), Some(b)) => same_counts(n, b),
        | _ => false,
      },
    },
  };
  verdict(pair)
}

/// The step summary: the runner's platform, the runtime versions, the artifact each ran, why a
/// report cannot pass, and the verdict last.
fn summary(node: &Read, browser: Option<&Read>, verdict: Verdict) -> String {
  let digest = |r: &Read| format!("`{}`", r.artifact.as_deref().unwrap_or("missing"));
  let (version, artifact) = match browser {
    | Some(b) => (b.version.clone(), digest(b)),
    | None => ("**NOT RUN**".to_string(), "none".to_string()),
  };
  let mut errors = String::new();
  for (runtime, read) in [("Node", Some(node)), ("Chrome", browser)] {
    if let Some(error) = read.and_then(|r| r.error.as_deref()) {
      errors += &format!("{runtime} error:\n\n```text\n{}\n```\n\n", error.trim_end());
    }
  }
  format!(
    "### Browser Wasm artifact (#1718)\n\nRunner: {}/{}\n\n| Runtime | Version | Artifact SHA-256 |\n|---|---|---|\n| \
     Node | {} | {} |\n| Chrome | {version} | {artifact} |\n\n{errors}Verdict: `{}`\n",
    env::consts::OS,
    env::consts::ARCH,
    node.version,
    digest(node),
    verdict.code()
  )
}

fn reports(node: &str, browser: &str) -> Result<(), String> {
  let (node, browser) = (load(node, "node")?, load_browser(browser)?);
  let verdict = decide(&node, browser.as_ref());
  let text = summary(&node, browser.as_ref(), verdict);
  print!("{text}");
  if let Ok(path) = env::var("GITHUB_STEP_SUMMARY") {
    let mut file = OpenOptions::new().append(true).create(true).open(&path).map_err(|e| format!("{path}: {e}"))?;
    file.write_all(text.as_bytes()).map_err(|e| format!("{path}: {e}"))?;
  }
  match verdict {
    | Verdict::Agree => Ok(()),
    | other => Err(format!("wasm reports: {}", other.code())),
  }
}

/// Runs `node <script> <args>` with its stdout written to `report`, and returns its exit.
fn node(script: &Path, args: &[&str], report: Option<&Path>) -> Result<Option<i32>, String> {
  node_with(script, args, report, &[])
}

/// Runs `node <script> <args>` as `node` does, with `env` added to its environment.
fn node_with(
  script: &Path,
  args: &[&str],
  report: Option<&Path>,
  env: &[(&str, &Path)],
) -> Result<Option<i32>, String> {
  let stdout = match report {
    | Some(path) => Stdio::from(fs::File::create(path).map_err(|e| format!("{}: {e}", path.display()))?),
    | None => Stdio::inherit(),
  };
  let status = Command::new("node")
    .arg(script)
    .args(args)
    .envs(env.iter().copied())
    .stdout(stdout)
    .status()
    .map_err(|e| format!("node {}: {e}", script.display()))?;
  Ok(status.code())
}

const NOT_RUN: &str = "\
=====================================================================
NOT RUN: headless Chrome. Neither CHROME_FOR_TESTING nor CHROME is
set, so only Node ran and this check fails. Set CHROME_FOR_TESTING to
a directory for the pinned Chrome for Testing, or CHROME to a Chrome
binary, and run it again.
=====================================================================";

/// The README sequence of the prototype: approve the module, run it in Node and in headless Chrome,
/// and check the two reports. Both runners run, so a failing one still leaves its report, and both
/// must exit 0 besides. All of Chrome's stderr goes to `chrome-stderr.log` beside the reports.
/// Without `CHROME_FOR_TESTING` or `CHROME` only Node runs, the banner says so, and the run fails.
fn run(prototype: &str, module: &str, out: &str) -> Result<(), String> {
  let set = |name: &str| env::var(name).ok().filter(|value| !value.is_empty());
  let chrome = match set("CHROME_FOR_TESTING") {
    | Some(dir) => Some(install_chrome(&dir)?),
    | None => set("CHROME"),
  };
  fs::create_dir_all(out).map_err(|e| format!("{out}: {e}"))?;
  let (dir, out) = (Path::new(prototype), Path::new(out));
  let inventory = dir.join("extensions.json");
  let (inventory, approval) = (inventory.to_string_lossy(), out.join("approval.json"));
  let approval = approval.to_string_lossy();
  let (node_report, browser_report) = (out.join("node.json"), out.join("browser.json"));
  let chrome_log = out.join("chrome-stderr.log");
  let approved = node(&dir.join("approve.mjs"), &[module, &inventory, &approval], None)?;
  if approved != Some(0) {
    return Err(format!("approve.mjs exited with {approved:?}"));
  }
  let in_node = node(&dir.join("run-node.mjs"), &[module, &inventory, &approval], Some(&node_report))?;
  let in_browser = match &chrome {
    | Some(chrome) => {
      let args = [chrome.as_str(), module, &inventory, &approval];
      node_with(&dir.join("run-browser.mjs"), &args, Some(&browser_report), &[("CHROME_STDERR_LOG", &chrome_log)])?
    },
    | None => {
      match fs::remove_file(&browser_report) {
        | Err(e) if e.kind() != ErrorKind::NotFound => return Err(format!("{}: {e}", browser_report.display())),
        | _ => {},
      }
      eprintln!("{NOT_RUN}");
      None
    },
  };
  reports(&node_report.to_string_lossy(), &browser_report.to_string_lossy())?;
  if (in_node, in_browser) != (Some(0), Some(0)) {
    return Err(format!("wasm run: run-node.mjs exited with {in_node:?}, run-browser.mjs with {in_browser:?}"));
  }
  Ok(())
}

/// The directories of the rlibs built for `target`, each once and in order.
/// `wasm_deps_domain::listed` picks the files, `wasm_deps_domain::first` leaves out every directory
/// already listed, and `wasm_deps_domain::outcome` decides whether the listing passes.
fn deps(artifacts: &str, target: &str) -> Result<(), String> {
  let raw = fs::read_to_string(artifacts).map_err(|e| format!("{artifacts}: {e}"))?;
  let mut dirs: Vec<Vec<u8>> = Vec::new();
  for line in raw.lines() {
    let row: Value = serde_json::from_str(line).map_err(|e| format!("{artifacts}: {e}"))?;
    let compiler_artifact = row["reason"] == "compiler-artifact";
    for file in row["filenames"].as_array().into_iter().flatten().filter_map(Value::as_str) {
      if listed(compiler_artifact, file.as_bytes(), target.as_bytes()) {
        let dir = Path::new(file).parent().ok_or_else(|| format!("{file}: no directory"))?;
        dirs.push(dir.display().to_string().into_bytes());
      }
    }
  }
  let mut printed: Vec<&[u8]> = (0..dirs.len()).filter(|&i| first(&dirs, i)).map(|i| dirs[i].as_slice()).collect();
  if outcome(!printed.is_empty()) == Outcome::NoRlib {
    return Err(format!("{artifacts}: no rlib built for {target}"));
  }
  printed.sort_unstable();
  for dir in printed {
    println!("{}", String::from_utf8_lossy(dir));
  }
  Ok(())
}

const CHROME_VERSION: &str = "159.0.8154.112";

/// The build pinned for the runner, from its OS and architecture.
fn runner_platform() -> Result<Platform, String> {
  let os = match env::consts::OS {
    | "linux" => Os::Linux,
    | "macos" => Os::Macos,
    | _ => Os::Other,
  };
  let arch = match env::consts::ARCH {
    | "x86_64" => Arch::X86_64,
    | "aarch64" => Arch::Aarch64,
    | _ => Arch::Other,
  };
  platform(os, arch).ok_or_else(|| {
    format!("Chrome for Testing {CHROME_VERSION} has no pinned build for {}/{}", env::consts::OS, env::consts::ARCH)
  })
}

/// Chrome for Testing's name for the build, and the binary's path inside its zip.
fn layout(platform: Platform) -> (&'static str, &'static str) {
  match platform {
    | Platform::Linux64 => ("linux64", "chrome-linux64/chrome"),
    | Platform::LinuxArm64 => ("linux-arm64", "chrome-linux-arm64/chrome"),
    | Platform::MacArm64 => {
      ("mac-arm64", "chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing")
    },
    | Platform::MacX64 => {
      ("mac-x64", "chrome-mac-x64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing")
    },
  }
}

fn hex(digest: &[u8; 32]) -> String {
  digest.iter().map(|b| format!("{b:02x}")).collect()
}

/// Installs the pinned Chrome for Testing build into `dir` and returns its binary. The zip is
/// downloaded unless `dir` already holds it. Its bytes are read once and checked with
/// `chrome_pin_domain::verified`; those same bytes, written to a private file the download path
/// never names, are what gets extracted, and the extracted binary must pass
/// `chrome_pin_domain::binary_verified` too. A download lands under a `.partial` name and is
/// renamed only once complete, and a zip that fails the check is removed, so neither a cut-off nor
/// a wrong download blocks the next run, which downloads the zip again.
fn install_chrome(dir: &str) -> Result<String, String> {
  let platform = runner_platform()?;
  let (name, binary) = layout(platform);
  fs::create_dir_all(dir).map_err(|e| format!("{dir}: {e}"))?;
  let zip = Path::new(dir).join(format!("chrome-{name}.zip"));
  if !zip.exists() {
    let url =
      format!("https://storage.googleapis.com/chrome-for-testing-public/{CHROME_VERSION}/{name}/chrome-{name}.zip");
    let partial = Path::new(dir).join(format!("chrome-{name}.zip.partial"));
    let status = Command::new("curl").args(["-sSfL", "-o"]).arg(&partial).arg(&url).status();
    if !status.map_err(|e| format!("curl: {e}"))?.success() {
      return Err(format!("{url}: download failed"));
    }
    fs::rename(&partial, &zip).map_err(|e| format!("{}: {e}", zip.display()))?;
  }
  let bytes = fs::read(&zip).map_err(|e| format!("{}: {e}", zip.display()))?;
  let digest: [u8; 32] = Sha256::digest(&bytes).into();
  if !verified(platform, &digest) {
    fs::remove_file(&zip).map_err(|e| format!("{}: {e}", zip.display()))?;
    return Err(format!("{}: SHA-256 {} is not the pinned one, so it was removed", zip.display(), hex(&digest)));
  }
  let private = tempfile::Builder::new().prefix(".verified-").tempdir_in(dir).map_err(|e| format!("{dir}: {e}"))?;
  let copy = private.path().join("chrome.zip");
  let mut file =
    fs::OpenOptions::new().write(true).create_new(true).open(&copy).map_err(|e| format!("{}: {e}", copy.display()))?;
  file.write_all(&bytes).map_err(|e| format!("{}: {e}", copy.display()))?;
  drop(file);
  let status = Command::new("unzip").args(["-q", "-o"]).arg(&copy).args(["-d", dir]).status();
  if !status.map_err(|e| format!("unzip: {e}"))?.success() {
    return Err(format!("{}: extraction failed", zip.display()));
  }
  let path = Path::new(dir).join(binary);
  let extracted: [u8; 32] = Sha256::digest(fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?).into();
  if !binary_verified(platform, &extracted) {
    return Err(format!("{}: SHA-256 {} is not the pinned binary", path.display(), hex(&extracted)));
  }
  Ok(path.display().to_string())
}

pub(super) fn execute(args: &[String]) {
  let result = match args {
    | [mode, prototype, module, out] if mode == "run" => run(prototype, module, out),
    | [mode, node, browser] if mode == "reports" => reports(node, browser),
    | [mode, artifacts, target] if mode == "deps" => deps(artifacts, target),
    | [mode, dir] if mode == "chrome" => install_chrome(dir).map(|binary| println!("{binary}")),
    | _ => Err(
      "expected wasm run <prototype> <module.wasm> <out> | wasm reports <node.json> <browser.json> | wasm deps \
       <artifacts.jsonl> <target> | wasm chrome <dir>"
        .into(),
    ),
  };
  if let Err(e) = result {
    eprintln!("{e}");
    process::exit(1);
  }
}
