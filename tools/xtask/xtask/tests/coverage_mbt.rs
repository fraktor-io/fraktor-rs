// SPDX-License-Identifier: Apache-2.0
//! Replay one complete Quint trace per fault with two independent objects.
#[cfg(unix)]
mod replay {
  use std::{
    cell::RefCell,
    env, fs,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    process::{self, Command, Output},
    rc::Rc,
  };

  use coverage_domain::accept;
  use md5::{Digest, Md5};
  use quint_connect::{
    runner::{run_test, Config, RunConfig},
    Driver, Result, State, Step,
  };
  use serde::Deserialize;
  use serde_json::{json, Value};

  // Model line 1 is printed as line 9991, so the views cross line 10000, where
  // `llvm-cov` drops the space between the nested gutter and the line number.
  const OFFSET: usize = 9990;

  fn row(line: usize, count: &str, source: &str) -> String {
    format!("{:>5}|{count:>7}|{source}\n", line + OFFSET)
  }

  // Both scenarios print these rows. In "macro_split" the line is not in a macro body.
  const METHOD: &str = "fn $method(&self) { run(self) }";

  fn is_method(scenario: &str) -> bool {
    matches!(scenario, "macro" | "macro_split")
  }

  fn source_rel_path(fault: &str, first: bool) -> &'static str {
    if fault == "out_of_scope" && first {
      "tools/demo/tests/outside.rs"
    } else if matches!(fault, "tools" | "out_of_scope") {
      "tools/demo/src/library_extension.rs"
    } else {
      "crates/demo/src/library_extension.rs"
    }
  }

  fn fixture(fault: &str, first: bool, rel_path: &str) -> (String, String, String, String) {
    let mut raw = String::new();
    let mut view = String::new();
    let mut funcs = String::new();
    let mut lf = 0;
    let covered = |n| u8::from(n != 2 && n != if first { 3 } else { 1 });
    for line in 1..=14 {
      let size = match line {
        | 1..=12 => 3,
        | 13 => 1,
        | _ => 7,
      };
      let source = match line {
        | 14 if is_method(fault) => METHOD,
        | 14 => "register(|system| run(system))",
        | _ => "work()",
      };
      let hit = covered(line);
      view += &row(line, &hit.to_string(), source);
      for i in 0..size {
        let name = match line {
          | 14 if is_method(fault) => format!("<demo::Port as demo::Query{0}>::method{0}", i % 5),
          | 14 => format!("caller{}::REGISTRATION::{{closure#0}}", i % 5),
          | _ => format!("fn{line}<{i}>"),
        };
        raw += &format!("FN:{},{name}\n", line + OFFSET);
        // Line 3 is unhit in the file view. One instance hits it, and in
        // "wrapped" another carries the -1 that cancelled that hit.
        let count = match (fault, line, i) {
          | ("wrapped" | "disagree", 3, 0) => "1".to_owned(),
          | ("wrapped", 3, 1) => "18.4E".to_owned(),
          | _ => hit.to_string(),
        };
        funcs += &format!("{name}:\n{}", row(line, &count, source));
        if size > 1 {
          let binary = u8::from(count != "0").to_string();
          view += &format!("  ------------------\n  | {name}:\n  |{}", row(line, &binary, source));
        }
      }
      lf += 1;
    }
    let file = env::current_dir().unwrap().join(rel_path);
    let sf = format!("SF:{}\n", file.display());
    raw = format!("{sf}{raw}FNF:{}\n", if fault == "group" { 18 } else { 14 });
    for i in 1..=lf {
      if fault != "missing" || i != 2 {
        raw += &format!("DA:{},{}\n", i + OFFSET, covered(i));
      }
    }
    let totals = if matches!(fault, "wrapped" | "disagree") { "LF:14\nLH:13\n" } else { "LF:14\nLH:12\n" };
    let totals = format!("{totals}end_of_record\n");
    (raw + &totals, sf + &totals, view, funcs)
  }

  fn tool(name: &str, args: &[String]) {
    let fault = env::var("SCENARIO").unwrap();
    let last = args.last().unwrap();
    match name {
      | "readelf" => println!("Build ID: {}", fs::read_to_string(last).unwrap()),
      | "llvm-objcopy" => {
        let mut header = [0u8; 32];
        header[..8].copy_from_slice(&Md5::digest(b"demo")[..8]);
        header[8] = 4;
        fs::write(last, header).unwrap();
      },
      | "llvm-profdata" if args.iter().any(|a| a == "--all-functions") => {
        println!("Counters:\n  demo:\n    Hash: 0x1234")
      },
      | "llvm-profdata" if args[0] == "show" => println!("Binary IDs:\n{}", fs::read_to_string(last).unwrap()),
      | "llvm-profdata" => {
        assert!(!args.iter().any(|s| s.contains("sparse")));
        let out = args.iter().position(|s| s == "-o").unwrap();
        let ids: Vec<_> = args[1..out].iter().map(|p| fs::read_to_string(p).unwrap()).collect();
        if fault == "clean" {
          assert_eq!(ids.len(), 2);
        }
        assert!(ids.iter().all(|id| id == &ids[0]));
        fs::write(&args[out + 1], &ids[0]).unwrap();
      },
      | "llvm-cov" => {
        assert!(args.iter().any(|a| a == "--num-threads=1"));
        assert!(!args.iter().any(|a| a == "--dump"));
        assert!(args.iter().any(|a| a.starts_with("--ignore-filename-regex=/(tests|")));
        let first = last.ends_with("one");
        let scenario = if first { &fault[..] } else { "clean" };
        if scenario == "abort" {
          process::abort()
        }
        if scenario == "unmapped" {
          eprintln!("error: failed to load coverage: '{last}': no coverage data found");
          process::exit(1)
        }
        if scenario == "mismatch" {
          eprintln!("warning: 13702 functions have mismatched data");
        }
        let rel_path = source_rel_path(&fault, first);
        let (lcov, summary, view, functions) = fixture(scenario, first, rel_path);
        if args[0] == "export" {
          assert!(args.iter().any(|a| a == "--format=lcov"));
          print!("{}", if args.iter().any(|a| a == "--summary-only") { summary } else { lcov });
        } else {
          let dir = args.iter().find_map(|a| a.strip_prefix("--output-dir=")).unwrap();
          let file = format!("{dir}/coverage{}/{rel_path}.txt", env::current_dir().unwrap().display());
          fs::create_dir_all(Path::new(&file).parent().unwrap()).unwrap();
          fs::write(file, if args.iter().any(|a| a == "--name-regex=.*") { functions } else { view }).unwrap();
        }
      },
      | _ => panic!("unknown tool"),
    }
  }

  fn cases() -> Value {
    serde_json::from_str(include_str!("data/coverage.json")).unwrap()
  }

  fn collect(root: &Path, name: &str, scenario: &str) -> (Value, Output, PathBuf) {
    let dir = root.join(name);
    let item = if scenario == "macro_split" { "mod demo" } else { "macro_rules! demo" };
    let last = if is_method(scenario) { METHOD } else { "work()" };
    let source = format!("{item} {{\n{}{last}\n}}", "work()\n".repeat(OFFSET + 12));
    let uses_tools = matches!(scenario, "tools" | "out_of_scope");
    let crate_dir = if uses_tools { "tools/demo" } else { "crates/demo" };
    fs::create_dir_all(dir.join(crate_dir).join("src")).unwrap();
    fs::write(dir.join(crate_dir).join("src/library_extension.rs"), &source).unwrap();
    if scenario == "out_of_scope" {
      fs::create_dir_all(dir.join("tools/demo/tests")).unwrap();
      fs::write(dir.join("tools/demo/tests/outside.rs"), &source).unwrap();
    }
    fs::create_dir_all(dir.join("coverage-work/target")).unwrap();
    fs::create_dir_all(dir.join("coverage-work/raw")).unwrap();
    fs::create_dir(dir.join("diagnostics")).unwrap();
    let manifest = dir.join(crate_dir).join("Cargo.toml");
    let packages = if uses_tools {
      json!([
        {"name": "demo", "manifest_path": manifest},
        {"name": "fraktor-examples", "manifest_path": dir.join("examples/Cargo.toml")},
      ])
    } else {
      json!([{"name": "demo", "manifest_path": manifest}])
    };
    fs::write(dir.join("diagnostics/metadata.json"), json!({"packages": packages}).to_string()).unwrap();
    for (obj, id) in [("one", "aaaa"), ("two", "bbbb")] {
      let bin = dir.join("coverage-work/target").join(obj);
      fs::write(&bin, id).unwrap();
      let raw = dir.join("coverage-work/raw").join(obj);
      fs::create_dir(&raw).unwrap();
      fs::write(raw.join("owner"), bin.to_str().unwrap()).unwrap();
      fs::write(raw.join("completed"), "").unwrap();
      let actual = if scenario == "swap" && obj == "one" { "bbbb" } else { id };
      fs::write(raw.join(format!("{actual}-1-1.profraw")), actual).unwrap();
      if scenario == "clean" && obj == "one" {
        fs::write(raw.join("bbbb-2-2.profraw"), "bbbb").unwrap();
        fs::write(dir.join("coverage-work/raw/aaaa-3-3.profraw"), "aaaa").unwrap();
      }
      if scenario == "child" && obj == "one" {
        fs::write(raw.join("cccc-2-2.profraw"), "cccc").unwrap();
      }
    }
    let run = Command::new(env!("CARGO_BIN_EXE_coverage"))
      .arg("collect")
      .current_dir(&dir)
      .env("SCENARIO", scenario)
      .env("PATH", root)
      .output()
      .unwrap();
    let trace = fs::read_to_string(dir.join("diagnostics/trace.json")).unwrap();
    (serde_json::from_str(&trace).unwrap(), run, dir)
  }

  fn rejects_swapped_profile(root: &Path) {
    let cases = cases();
    let (observed, ..) = collect(root, "swap-as-clean", "swap");
    let expected = cases["clean"].as_array().unwrap();
    let diverged = observed.as_array().unwrap().iter().zip(expected).position(|(row, model)| row != model);
    assert_eq!(diverged, Some(1), "a swapped profile must leave the clean trace at `dense`");
  }

  // "disagree" is the "wrapped" fixture without the wrapped count. Replayed
  // against the "wrapped" trace, it must first diverge at the gate.
  fn rejects_unwrapped_disagreement(root: &Path) {
    let cases = cases();
    let (observed, ..) = collect(root, "disagree-as-wrapped", "disagree");
    let expected = cases["wrapped"].as_array().unwrap();
    let diverged = observed.as_array().unwrap().iter().zip(expected).position(|(row, model)| row != model);
    assert_eq!(diverged, Some(4), "an unwrapped disagreement must leave the wrapped trace at `gate`");
  }

  // An in-scope object without coverage mappings must not count as an empty
  // export. Replayed against the "clean" trace, it must first diverge at `reconcile`.
  fn rejects_unmapped_object(root: &Path) {
    let cases = cases();
    let (observed, run, dir) = collect(root, "unmapped-as-clean", "unmapped");
    let expected = cases["clean"].as_array().unwrap();
    let diverged = observed.as_array().unwrap().iter().zip(expected).position(|(row, model)| row != model);
    assert_eq!(diverged, Some(3), "an unmapped object must leave the clean trace at `reconcile`");
    assert_eq!(
      (run.status.code(), String::from_utf8_lossy(&run.stderr).as_ref()),
      (Some(1), "coverage inputs or reports failed verification\n"),
      "an unmapped object must fail verification, not export an empty report"
    );
    assert!(!dir.join("llvm.info").exists());
    assert!(fs::read_to_string(dir.join("diagnostics/aaaa/status")).unwrap().contains("lcov exit status: 1"));
  }

  // A canonical workspace file outside measured package `src/` roots (such as
  // `tests/`) must fail closed in `report::include`. Replayed against the
  // "tools" trace, it must first diverge at `gate`.
  fn rejects_out_of_scope_source(root: &Path) {
    let cases = cases();
    let (observed, run, dir) = collect(root, "out-of-scope-as-tools", "out_of_scope");
    let expected = cases["tools"].as_array().unwrap();
    let diverged = observed.as_array().unwrap().iter().zip(expected).position(|(row, model)| row != model);
    assert_eq!(diverged, Some(4), "an out-of-scope source file must leave the tools trace at `gate`");
    assert_eq!(
      (run.status.code(), String::from_utf8_lossy(&run.stderr).as_ref()),
      (Some(1), "coverage inputs or reports failed verification\n"),
      "an out-of-scope source file must fail verification"
    );
    assert!(!dir.join("llvm.info").exists());
    let log = fs::read_to_string(dir.join("diagnostics/aaaa/reconciliation.log")).unwrap();
    assert!(log.contains("unexpected source") && log.contains("tools/demo/tests/outside.rs"), "{log}");
  }

  #[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
  struct View {
    phase:     String,
    complete:  bool,
    checked:   bool,
    published: bool,
  }

  /// The trace that the coverage CLI wrote for `scenario`, compared one action at a time.
  struct Pipeline<'a> {
    root:     &'a Path,
    scenario: &'static str,
    trace:    Vec<View>,
    seen:     Rc<RefCell<Vec<(String, View)>>>,
  }

  impl State<Pipeline<'_>> for View {
    fn from_driver(driver: &Pipeline) -> Result<Self> {
      Ok(driver.seen.borrow().last().expect("an action before each comparison").1.clone())
    }
  }

  impl Driver for Pipeline<'_> {
    type State = View;

    fn step(&mut self, step: &Step) -> Result {
      let index = match step.action_taken.as_str() {
        | "replay" => {
          let (trace, ..) = collect(self.root, &format!("connect-{}", self.scenario), self.scenario);
          self.trace = serde_json::from_value(trace)?;
          0
        },
        | "selectProfiles" => 1,
        | "exportObjects" => 2,
        | "reconcileViews" => 3,
        | "applyGate" => 4,
        | "publish" => 5,
        | other => panic!("unexpected coverage action {other}"),
      };
      self.seen.borrow_mut().push((step.action_taken.clone(), self.trace[index].clone()));
      Ok(())
    }
  }

  /// Plays the "macro" walk of the model against the pipeline that collects `scenario`.
  fn replay_macro(root: &Path, scenario: &'static str) -> (Result, Vec<(String, View)>) {
    let seen = Rc::new(RefCell::new(Vec::new()));
    let driver = Pipeline { root, scenario, trace: Vec::new(), seen: Rc::clone(&seen) };
    let result = run_test(driver, Config {
      test_name:  format!("coverage pipeline, {scenario}"),
      gen_config: RunConfig {
        spec:        concat!(env!("CARGO_MANIFEST_DIR"), "/../specs/coverage_pipeline.qnt").into(),
        main:        None,
        init:        Some("replay(\"macro\")".into()),
        step:        None,
        max_samples: Some(1),
        max_steps:   Some(5),
        seed:        "0x3479".into(),
      },
    });
    let seen = seen.take();
    (result, seen)
  }

  // Five traits get their method from one line of a macro, so LLVM reports one group.
  fn publishes_macro_methods(root: &Path) {
    let (result, seen) = replay_macro(root, "macro");
    result.unwrap();
    let published = View { phase: "done".into(), complete: true, checked: true, published: true };
    assert_eq!((seen.len(), seen.last()), (6, Some(&("publish".into(), published))));
  }

  // Without the shared macro site each trait keeps its own group: 18 groups against
  // `FNF:14`. This is what a reconciliation without the grouping of macro methods reports.
  fn rejects_split_macro_methods(root: &Path) {
    let (result, seen) = replay_macro(root, "macro_split");
    let error = result.expect_err("split macro methods must leave the macro walk at `applyGate`");
    assert!(error.to_string().contains("State invariant failed"), "`checked` must diverge: {error:#}");
    let unchecked = View { phase: "gate".into(), complete: true, checked: false, published: false };
    assert_eq!(
      (seen.len(), seen.last()),
      (5, Some(&("applyGate".into(), unchecked))),
      "split macro methods must first diverge at step 4 `applyGate`, in `checked`"
    );
    let log = fs::read_to_string(root.join("connect-macro_split/diagnostics/aaaa/reconciliation.log")).unwrap();
    assert!(log.contains("FNF:14 (ambiguous function groups near <demo::Port as demo::Query1>::method1)"), "{log}");
  }

  pub fn run() {
    let args: Vec<_> = env::args().collect();
    let name = Path::new(&args[0]).file_name().unwrap().to_str().unwrap();
    if matches!(name, "llvm-cov" | "llvm-profdata" | "readelf" | "llvm-objcopy") {
      return tool(name, &args[1..]);
    }
    let cli = env!("CARGO_BIN_EXE_coverage");
    let root = env::temp_dir().join(format!("coverage-mbt-%workspace-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let root = root.canonicalize().unwrap();
    for tool in ["llvm-cov", "llvm-profdata", "readelf", "llvm-objcopy"] {
      symlink(env::current_exe().unwrap(), root.join(tool)).unwrap();
    }
    let cases = cases();
    assert_eq!(cases.as_object().unwrap().len(), 13);
    for (fault, expected) in cases.as_object().unwrap() {
      let (observed, run, dir) = collect(&root, fault, fault);
      assert_eq!(&observed, expected, "{fault} {}", String::from_utf8_lossy(&run.stderr));
      for (step, model) in expected.as_array().unwrap().iter().enumerate() {
        let gate = model[0] == "done" && accept(model[1] == true, model[2] == true, false, false);
        assert_eq!(model[3] == true, gate, "{fault} step {step} publishes outside the coverage gate");
      }
      assert_eq!(run.status.success(), expected[5][3] == true);
      if matches!(&fault[..], "wrapped" | "disagree") {
        let agrees = coverage_domain::lines_agree(Some(false), Some(true), fault == "wrapped");
        assert_eq!(run.status.success(), agrees, "{fault}: line 3 decision");
        let log = dir.join("diagnostics/aaaa/reconciliation.log");
        assert_eq!(log.exists(), !agrees, "{fault}: reconciliation log");
        if !agrees {
          assert!(fs::read_to_string(log).unwrap().contains("9993|      0|work() (function and file lines disagree)"));
        }
      }
      assert_eq!(dir.join("llvm.info").exists(), run.status.success());
      assert!(dir.join("diagnostics/bbbb/status").exists());
      if fault == "mismatch" {
        let status = fs::read_to_string(dir.join("diagnostics/aaaa/status")).unwrap();
        assert!(status.contains("mismatches=13702"));
        let hashes = fs::read_to_string(dir.join("diagnostics/aaaa/rejected-hashes.txt")).unwrap();
        assert!(hashes.contains("demo requested=0x0"));
      }
      if fault == "abort" {
        assert!(fs::read_to_string(dir.join("diagnostics/aaaa/status")).unwrap().contains("signal: 6"));
      }
      if run.status.success() {
        let lines = fs::read_to_string(dir.join("llvm.info")).unwrap();
        assert!(lines.contains("DA:9992,0\n"));
        assert_eq!(lines.matches("DA:").count(), 14);
        assert!(lines.contains("LF:14\nLH:13"));
        let summary = fs::read_to_string(dir.join("diagnostics/summary.txt")).unwrap();
        assert!(summary.contains("| `demo` | 13 | 14 | 92.86% |"));
        assert!(summary.contains("| **Total** | **13** | **14** | **92.86%** |"));
        assert!(summary.contains("### Largest uncovered areas"));
        assert!(summary.contains("### Scope, exclusions, and omitted crates"));
        if fault == "tools" {
          assert!(lines.contains("/tools/demo/src/library_extension.rs\n"));
          assert!(summary.contains("| `tools/demo/src/library_extension.rs` | 1 | 13 / 14 | 92.86% |"));
          assert!(summary.contains("`fraktor-examples`:"));
        }
      } else {
        let summary = fs::read_to_string(dir.join("diagnostics/summary.txt")).unwrap();
        assert!(summary.contains("## Linux line coverage baseline (FAILED)"));
        assert!(summary.contains("linux-coverage-evidence"));
        if fault == "abort" {
          assert!(summary.contains("| Per-object LLVM export | `failed` |"));
          assert!(summary.contains("| Reconciliation & workspace scope | `incomplete` |"));
          assert!(summary.contains("aaaa: lcov signal: 6"));
        }
        if fault == "out_of_scope" {
          let log = fs::read_to_string(dir.join("diagnostics/aaaa/reconciliation.log")).unwrap();
          assert!(log.contains("unexpected source") && log.contains("tools/demo/tests/outside.rs"), "{log}");
        }
      }
    }
    rejects_swapped_profile(&root);
    rejects_unwrapped_disagreement(&root);
    rejects_unmapped_object(&root);
    rejects_out_of_scope_source(&root);
    publishes_macro_methods(&root);
    rejects_split_macro_methods(&root);
    let mut paths = Vec::new();
    for _ in 0..2 {
      let out = Command::new(cli)
        .arg("launch")
        .args(["/usr/bin/printenv", "LLVM_PROFILE_FILE"])
        .env("COVERAGE_RAW", &root)
        .output()
        .unwrap();
      assert!(out.status.success());
      let path = String::from_utf8(out.stdout).unwrap();
      assert!(path.ends_with("/%b-%p-%m.profraw\n"));
      assert!(!path.contains("coverage-binary"));
      assert!(String::from_utf8(out.stderr).unwrap().starts_with("coverage-binary="));
      paths.push(path);
    }
    assert_ne!(paths[0], paths[1]);
    let reexec_raw = root.join("reexec-raw");
    fs::create_dir(&reexec_raw).unwrap();
    let reexec_out = Command::new(cli)
      .arg("launch")
      .args([
        "/bin/sh",
        "-c",
        "test -z \"${CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER:-}\" && test -n \"${COVERAGE_RAW:-}\" && test -n \"${LLVM_PROFILE_FILE:-}\" && printf 'running 1 test\\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 122 filtered out; finished in 0.00s\\ntest result: ok. 123 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.55s\\n'",
      ])
      .env("COVERAGE_RAW", &reexec_raw)
      .env("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER", format!("{cli} launch"))
      .output()
      .unwrap();
    assert!(reexec_out.status.success());
    let launch_dir = fs::read_dir(&reexec_raw).unwrap().next().unwrap().unwrap().path();
    assert!(launch_dir.join("completed").is_file());
    assert_eq!(fs::read_to_string(launch_dir.join("passed")).unwrap(), "123");
    let wf = include_str!("../../../../.github/workflows/linux-coverage.yml");
    assert!(!wf.contains("--dump"));
    assert!(wf.contains("if: always()"));
    assert!(wf.contains("cargo run"));
    assert!(wf.contains("linux-coverage-evidence"));
    for artifact in ["linux-coverage-html", "linux-coverage-lcov"] {
      let step = wf.split("      - uses:").find(|s| s.contains(artifact)).unwrap();
      assert!(!step.contains("if:"));
      assert!(wf.find("cargo run").unwrap() < wf.find(artifact).unwrap());
    }
    fs::remove_dir_all(root).unwrap();
    println!("{}", json!({"traces":13,"states":78}));
  }
}
fn main() {
  #[cfg(unix)]
  replay::run();
}
