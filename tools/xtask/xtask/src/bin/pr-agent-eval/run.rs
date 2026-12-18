// SPDX-License-Identifier: Apache-2.0
//! Runs the pinned PR-Agent CLI once per frozen pull request and command, and stores the model
//! output only. PR-Agent's own stdout and stderr are discarded, so its logs never reach ours.
use std::{
  collections::BTreeMap,
  env, fs,
  path::{Path, PathBuf},
  process::{Command, Stdio},
};

use serde_json::{json, Value};

use crate::{
  data::{self, ISOLATION, RUNNER_SECRETS},
  scrub::Secrets,
  Result,
};

pub struct Args {
  pub data:    PathBuf,
  pub out:     PathBuf,
  pub arm:     String,
  pub run:     u32,
  pub tier:    Option<u8>,
  pub sandbox: Option<PathBuf>,
  pub best:    Option<String>,
}

pub fn run(args: &Args) -> Result<()> {
  let manifest = data::manifest(&args.data)?;
  if args.run == 0 || args.run > manifest.runs {
    return Err(format!("--run must be 1..={}", manifest.runs).into());
  }
  let (arm_env, model_env) = data::arm_env(&args.data, &args.arm, args.best.as_deref())?;
  let model = model_env.map(|name| env::var(&name).map_err(|_| format!("{name} is not set"))).transpose()?;
  let sandbox: BTreeMap<String, String> = match &args.sandbox {
    | Some(path) => data::read_json(path)?,
    | None => BTreeMap::new(),
  };
  let runner: Vec<String> = RUNNER_SECRETS.iter().filter_map(|k| env::var(k).ok()).collect();
  let sandbox_repos = sandbox.values().filter_map(|url| sandbox_repo(url)).map(str::to_owned);
  let secrets_owned: Vec<String> = runner.into_iter().chain(model.clone()).chain(sandbox_repos).collect();
  let secrets = Secrets::new(secrets_owned.iter().map(String::as_str));
  let dir = args.out.join(&args.arm).join(format!("run-{}", args.run));
  fs::create_dir_all(&dir)?;
  let scratch = tempfile::tempdir()?;
  let mut failed = 0;
  for (id, entry) in manifest.entries() {
    let tier = if id.starts_with("t1-") { 1 } else { 2 };
    if args.tier.is_some_and(|t| t != tier) {
      continue;
    }
    let url = if tier == 1 {
      format!("https://github.com/{}/pull/{}", manifest.repository, entry.pr)
    } else {
      sandbox.get(&entry.pr.to_string()).cloned().ok_or_else(|| format!("--sandbox has no pull request for {id}"))?
    };
    for command in &manifest.commands {
      let dest = dir.join(format!("{id}.{command}.json"));
      if dest.exists() {
        continue;
      }
      let raw = scratch.path().join(format!("{id}.{command}.json"));
      let mut cmd = pr_agent(&url, command, &raw);
      cmd.envs(&arm_env).envs(model.iter().map(|m| ("CONFIG__MODEL", m))).envs(ISOLATION);
      match cmd.status() {
        | Ok(status) if status.success() && raw.is_file() => store(&raw, &dest, command, &secrets)?,
        | _ => {
          println!("command_failed entry={id} command={command}");
          failed += 1;
        },
      }
    }
  }
  if failed > 0 {
    return Err(format!("{failed} PR-Agent commands failed; rerun to retry only those").into());
  }
  Ok(())
}

/// The CLI with `--json-output` placed before the command, where the 0.50.0 parser reads it.
/// Of the `SECTION__KEY` settings in the environment only runner secrets are inherited, so an
/// operator's shell cannot change an arm.
fn pr_agent(url: &str, command: &str, raw: &Path) -> Command {
  let python = env::var("PR_AGENT_EVAL_PYTHON").unwrap_or_else(|_| "python3".to_owned());
  let mut cmd = Command::new(python);
  cmd
    .args(["-m", "pr_agent.cli", &format!("--pr_url={url}")])
    .arg(format!("--json-output={}", raw.display()))
    .arg(command)
    .stdin(Stdio::null())
    .stdout(Stdio::null())
    .stderr(Stdio::null());
  if env::var_os("OPENAI__KEY").is_none() {
    cmd.env("OPENAI__KEY", "unused");
  }
  for (key, _) in env::vars() {
    if key.contains("__") && !RUNNER_SECRETS.contains(&key.as_str()) {
      cmd.env_remove(key);
    }
  }
  cmd
}

/// The `owner/name` of a sandbox pull request URL, which also covers the URL itself.
fn sandbox_repo(url: &str) -> Option<&str> {
  let path = url.split_once("://")?.1.split_once('/')?.1;
  path.split("/pull/").next()
}

fn store(raw: &Path, dest: &Path, command: &str, secrets: &Secrets) -> Result<()> {
  let output: Value = serde_json::from_str(&fs::read_to_string(raw)?)?;
  fs::remove_file(raw)?;
  let mut kept = match command {
    | "review" => json!({"review": output["review"]}),
    | _ => json!({"code_suggestions": output["code_suggestions"]}),
  };
  secrets.scrub(&mut kept);
  let text = serde_json::to_string_pretty(&kept)? + "\n";
  if secrets.leak(&text) {
    return Err("secret_in_output".into());
  }
  fs::write(dest, text)?;
  Ok(())
}
