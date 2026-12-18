// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/coverage_badge.qnt` states through the real `coverage-badge` binary.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{id, Command, Output},
  sync::atomic::{AtomicUsize, Ordering},
};

use coverage_badge_domain::tenths as domain_tenths;
use serde_json::Value;

const BIN: &str = env!("CARGO_BIN_EXE_coverage-badge");

/// A fresh, empty working directory per call.
fn scratch() -> PathBuf {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let dir = env::temp_dir().join(format!("coverage-badge-{}-{}", id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  if dir.exists() {
    fs::remove_dir_all(&dir).unwrap();
  }
  fs::create_dir_all(&dir).unwrap();
  dir
}

/// `lf` lines split over two `SF` records, the first `lh` of them hit.
fn lcov(lf: u64, lh: u64) -> String {
  let mut text = String::new();
  for (file, lines) in [("a.rs", 0..lf / 2), ("b.rs", lf / 2..lf)] {
    text += &format!("SF:{file}\n");
    let found = lines.end - lines.start;
    let hits = lines.clone().filter(|n| *n < lh).count();
    for n in lines {
      text += &format!("DA:{},{}\n", n + 1, if n < lh { n % 3 + 1 } else { 0 });
    }
    text += &format!("LF:{found}\nLH:{hits}\nend_of_record\n");
  }
  text
}

/// Writes the `llvm.info` a Quint input kind describes, or nothing for `missing`.
fn write_input(dir: &Path, kind: &str, lf: u64, lh: u64) -> PathBuf {
  let path = dir.join("llvm.info");
  let text = match kind {
    | "valid" => lcov(lf, lh),
    | "missing" => return path,
    | "empty" => String::new(),
    | "malformed" => lcov(lf, lh).replacen("DA:", "FN:1,main\nDA:", 1),
    | "inconsistent" => {
      // The last LH header claims one more hit than its DA records show.
      let text = lcov(lf, lh.min(lf));
      let at = text.rfind("LH:").unwrap();
      let (head, tail) = text.split_at(at);
      let (shown, rest) = tail[3..].split_once('\n').unwrap();
      format!("{head}LH:{}\n{rest}", shown.parse::<u64>().unwrap() + 1)
    },
    | other => panic!("unknown input kind {other}"),
  };
  fs::write(&path, text).unwrap();
  path
}

fn run(dir: &Path, lcov: &Path) -> (Output, Option<String>) {
  let out = dir.join("coverage.json");
  let output = Command::new(BIN).arg("--lcov").arg(lcov).arg("--out").arg(&out).output().unwrap();
  (output, fs::read_to_string(&out).ok())
}

/// `78.4%` -> `784`.
fn tenths_of(message: &str) -> i64 {
  let (whole, tenth) = message.strip_suffix('%').unwrap().split_once('.').unwrap();
  whole.parse::<i64>().unwrap() * 10 + tenth.parse::<i64>().unwrap()
}

/// The first state whose observation differs, with the differing fields.
fn replay(mutation: Option<(usize, &str)>) -> Result<(), (usize, Vec<&'static str>)> {
  let states: Vec<Value> = serde_json::from_str(include_str!("coverage_badge.json")).unwrap();
  assert_eq!(states.len(), 24);
  for (step, expected) in states.iter().enumerate() {
    let mut kind = expected["kind"].as_str().unwrap();
    let mut lf = expected["lf"].as_u64().unwrap();
    let mut lh = expected["lh"].as_u64().unwrap();
    match mutation {
      | Some((at, "extra_hit")) if at == step => lh += 1,
      | Some((at, "drop_hit")) if at == step => lh -= 1,
      | Some((at, "add_hit_line")) if at == step => (lf, lh) = (lf + 1, lh + 1),
      | Some((at, "repair")) if at == step => kind = "valid",
      | _ => {},
    }
    let dir = scratch();
    let input = write_input(&dir, kind, lf, lh);
    let (output, badge) = run(&dir, &input);
    let exit = i64::from(output.status.code().unwrap());
    let (tenths, color) = match &badge {
      | Some(text) => {
        let json: Value = serde_json::from_str(text).unwrap();
        assert_eq!((json["schemaVersion"].as_i64(), json["label"].as_str()), (Some(1), Some("coverage")));
        (tenths_of(json["message"].as_str().unwrap()), json["color"].as_str().unwrap().to_string())
      },
      | None => (-1, String::new()),
    };
    if exit == 0 {
      assert!(output.stderr.is_empty(), "step {step}: {}", String::from_utf8_lossy(&output.stderr));
    } else {
      assert!(output.stdout.is_empty() && output.stderr.starts_with(b"coverage-badge: "), "step {step}");
    }
    fs::remove_dir_all(&dir).unwrap();
    let mut diverged = Vec::new();
    if exit != expected["exit"].as_i64().unwrap() {
      diverged.push("exit");
    }
    if badge.is_some() != expected["written"].as_bool().unwrap() {
      diverged.push("written");
    }
    if tenths != expected["tenths"].as_i64().unwrap() {
      diverged.push("tenths");
    }
    if color != expected["color"].as_str().unwrap() {
      diverged.push("color");
    }
    // The domain decision alone must agree with the spec for every well-formed input.
    let domain = domain_tenths(lh, lf).map_or(-1, |t| i64::try_from(t).unwrap());
    if kind == "valid" && domain != expected["tenths"].as_i64().unwrap() {
      diverged.push("domain");
    }
    if !diverged.is_empty() {
      return Err((step, diverged));
    }
  }
  Ok(())
}

#[test]
fn coverage_badge_replays() {
  assert_eq!(replay(None), Ok(()));
}

#[test]
fn rejects_coverage_badge_mutants() {
  let all = vec!["exit", "written", "tenths", "color", "domain"];
  for (mutant, expected) in [
    ((0, "extra_hit"), (0, vec!["tenths", "domain"])),
    ((2, "drop_hit"), (2, vec!["tenths", "color", "domain"])),
    ((14, "extra_hit"), (14, vec!["tenths", "color", "domain"])),
    ((18, "add_hit_line"), (18, all.clone())),
    ((21, "repair"), (21, all.clone())),
    ((23, "repair"), (23, all)),
  ] {
    assert_eq!(replay(Some(mutant)), Err(expected), "mutant {mutant:?}");
  }
}

#[test]
fn writes_the_badge_and_summary_for_a_valid_input() {
  let dir = scratch();
  let input = write_input(&dir, "valid", 1000, 784);
  let (output, badge) = run(&dir, &input);
  assert_eq!(output.status.code(), Some(0));
  assert_eq!(
    badge.as_deref(),
    Some("{\"color\":\"yellowgreen\",\"label\":\"coverage\",\"message\":\"78.4%\",\"schemaVersion\":1}\n")
  );
  assert_eq!(
    String::from_utf8(output.stdout).unwrap(),
    "## Linux line coverage badge\n\n| Metric | Value |\n|---|---:|\n| Total lines (`LF`) | 1000 |\n| Covered lines \
     (`LH`) | 784 |\n| Line coverage | 78.4% |\n| Badge color | `yellowgreen` |\n"
  );
  fs::remove_dir_all(&dir).unwrap();
}

/// Runs `args` (with `{dir}` replaced) against `content` and returns (exit, stderr, files left in
/// dir).
fn reject(content: Option<&str>, args: &[&str]) -> (i32, String, Vec<String>) {
  let dir = scratch();
  if let Some(text) = content {
    fs::write(dir.join("llvm.info"), text).unwrap();
  }
  let root = dir.to_str().unwrap();
  let output = Command::new(BIN).args(args.iter().map(|a| a.replace("{dir}", root))).output().unwrap();
  let mut files: Vec<String> =
    fs::read_dir(&dir).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
  files.sort();
  fs::remove_dir_all(&dir).unwrap();
  assert!(output.stdout.is_empty());
  (output.status.code().unwrap(), String::from_utf8(output.stderr).unwrap().replace(root, "{dir}"), files)
}

#[test]
fn fails_closed_with_exact_diagnostics_and_no_badge() {
  let args = ["--lcov", "{dir}/llvm.info", "--out", "{dir}/coverage.json"];
  let input = vec!["llvm.info".to_string()];
  let record = "SF:a.rs\nDA:1,1\nDA:2,0\nLF:2\nLH:1\nend_of_record\n";
  let cases: Vec<(Option<String>, &str)> = vec![
    (None, "cannot read {dir}/llvm.info: No such file or directory (os error 2)"),
    (Some(String::new()), "{dir}/llvm.info is empty"),
    (Some("\n".into()), "line 1: unexpected LCOV record"),
    (Some("SF:a.rs\nLF:0\nLH:0\nend_of_record\n".into()), "LF total is 0"),
    (Some(record.replace("LH:1", "LH:2")), "line 6: LF/LH disagree with DA records"),
    (Some(record.replace("LF:2", "LF:3")), "line 6: LF/LH disagree with DA records"),
    (Some(record.replace("DA:2,0\n", "DA:1,0\n")), "line 3: duplicate DA line"),
    (Some(record.replace("DA:2,0", "DA:2,x")), "line 3: malformed DA record"),
    (Some(record.replace("DA:2,0", "DA:0,1")), "line 3: malformed DA record"),
    (Some(record.replace("DA:2,0", "DA:2,0,abc")), "line 3: malformed DA record"),
    (Some(record.replace("LF:2", "LF:-2")), "line 4: malformed LF record"),
    (Some(record.replace("LH:1", "LH:one")), "line 5: malformed LH record"),
    (Some(record.replace("LF:2\nLH:1\n", "LH:1\nLF:2\n")), "line 4: unexpected LCOV record"),
    (Some(record.replace("LF:2\n", "LF:2\nDA:3,1\n")), "line 5: unexpected LCOV record"),
    (Some(record.replace("DA:1,1", "BRDA:1,0,0,1")), "line 2: unexpected LCOV record"),
    (Some(record.replace("\nend_of_record\n", "\n")), "missing end_of_record"),
    (Some(format!("{record}{record}")), "line 7: duplicate SF record"),
    (Some(format!("TN:\n{record}")), "line 1: unexpected LCOV record"),
  ];
  for (content, message) in cases {
    assert_eq!(
      reject(content.as_deref(), &args),
      (1, format!("coverage-badge: {message}\n"), if content.is_some() { input.clone() } else { vec![] }),
      "{content:?}"
    );
  }
  let usage = "coverage-badge: usage: coverage-badge --lcov <llvm.info> --out <coverage.json>\n".to_string();
  for bad in [&args[..2], &["--lcov", "{dir}/llvm.info", "--output", "{dir}/coverage.json"][..], &[][..]] {
    assert_eq!(reject(Some(record), bad), (2, usage.clone(), input.clone()), "{bad:?}");
  }
}
