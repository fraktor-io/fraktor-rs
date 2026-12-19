// SPDX-License-Identifier: Apache-2.0
//! `xtask wasm deps|chrome` (#1718). `deps` lists the directories of the rlibs a cargo build wrote
//! for one target, read from its `--message-format=json` output, for the `-L dependency=` flags of
//! `tools/wasm-registration/replay.sh`, the #751 registration replay. `chrome` installs the pinned
//! Chrome for Testing build for the runner into a directory and prints its binary, after checking
//! the zip's SHA-256 against the digest pinned in `chrome-pin-domain`.
use std::{
  env, fs,
  io::Write,
  path::Path,
  process::{self, Command},
};

use chrome_pin_domain::{binary_verified, platform, verified, Arch, Os, Platform};
use serde_json::Value;
use sha2::{Digest, Sha256};
use wasm_deps_domain::{first, listed, outcome, Outcome};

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
    | [mode, artifacts, target] if mode == "deps" => deps(artifacts, target),
    | [mode, dir] if mode == "chrome" => install_chrome(dir).map(|binary| println!("{binary}")),
    | _ => Err("expected wasm deps <artifacts.jsonl> <target> | wasm chrome <dir>".into()),
  };
  if let Err(e) = result {
    eprintln!("{e}");
    process::exit(1);
  }
}
