// SPDX-License-Identifier: Apache-2.0
//! English issue, comment, and step-summary formatting for `xtask quint-net publish` (#2117).

use super::{
  model::{
    JobResult, Outcome, SummaryEntry, SummaryStatus, WorkflowRun, DEPLOY_BUILD_JOB, DEPLOY_JOBS, SWITCHED_PARTS,
    SWITCH_FILE,
  },
  parse::{is_net_part, quint_part, receipt},
};

/// The trigger and impact texts of a Quint part, which only `main` runs (#1786).
const QUINT_TEXT: (&str, &str) = (
  "Spec-checking jobs (`specs`, `fixtures`, and `mutants` in `ci.yml`, plus weekly `Quint Verify (Full)`) do not run \
   on pull requests and are caught by the `main` safety net (#1786).",
  "Because pull requests do not run spec-only checks, this breakage is already on `main`. Until it is fixed, \
   subsequent PRs can merge without noticing it.",
);
/// The texts of every other job (#2219).
const MAIN_TEXT: (&str, &str) = (
  "Nothing caught this failure before it reached `main` (#2219).",
  "This breakage is already on `main`. A gate that compares only the changed files, such as `mbt-replay-policy`, can \
   pass on the next push although the violation is still there.",
);

/// The commit that is online. The result of a run does not tell it: Wrangler can fail after the
/// upload, and a success does not check the custom domain (#2241).
const DEPLOYED_COMMIT: &str = "https://docs.fraktor.io/deployed-commit.txt";
/// Why the build of the documentation site can fail (#2241).
const DEPLOY_BUILD_CAUSE: &str = "\
- This job uses no credentials and does not contact Cloudflare. The cause is in the repository, such as a rustdoc \
  warning or a broken page or link, or it is a failed download. Fix a cause in the repository with a pull request to \
  `main`.";
/// Why the other causes in `DEPLOY_JOBS` can occur (#2241).
const DEPLOY_OWNER_CAUSE: &str = "\
- The cause can need the repository owner: an expired token, a missing variable or Pages project, or an outage at \
  Cloudflare. A bot must leave those to the owner and must not use the credentials.";

/// What to do about a failed `Docs deploy` run, whether a job failed or timed out (#2241).
fn deploy_recovery(name: &str) -> String {
  let cause = if name == DEPLOY_BUILD_JOB { DEPLOY_BUILD_CAUSE } else { DEPLOY_OWNER_CAUSE };
  format!(
    "- Fix the cause that the job log shows.\n{cause}\n- Do not rerun the failed run. A rerun publishes the old commit \
     of that run.\n- Start a new `Docs deploy` run on `main`. Check that it succeeds and that \
     {DEPLOYED_COMMIT} shows its commit."
  )
}

pub(super) struct IssueBodyInput<'a> {
  pub(super) sha: &'a str,
  pub(super) run_url: &'a str,
  pub(super) job: &'a JobResult,
  pub(super) pr: Option<&'a str>,
  pub(super) switch_line: Option<usize>,
  pub(super) commits: &'a str,
}

pub(super) struct CommentInput<'a> {
  pub(super) sha: &'a str,
  pub(super) run_id: u64,
  pub(super) attempt: u32,
  pub(super) run_url: &'a str,
  pub(super) job: &'a JobResult,
  pub(super) switch_line: Option<usize>,
}

fn short_sha(sha: &str) -> &str {
  let end = sha.len().min(9);
  &sha[..end]
}

pub(super) fn commit_range(last_green: Option<&str>, commits: Option<&[(String, String)]>) -> String {
  let Some(green) = last_green else {
    return "Could not read the last green hourly run on main, so the commit range is unknown. Earlier commits before \
            the failing commit may also be involved."
      .to_string();
  };
  let green_short = short_sha(green);
  let Some(list) = commits else {
    return format!(
      "Last green commit on main: {green_short}. Could not read the commit list since then, so the commit range is \
       unknown."
    );
  };
  let noun = if list.len() == 1 { "commit" } else { "commits" };
  let header = format!(
    "Last green commit on main: {green_short}. {} {noun} from that commit through the failing commit:",
    list.len()
  );
  if list.is_empty() {
    return header;
  }
  let lines: Vec<String> = list.iter().map(|(sha, subject)| format!("- {} {subject}", short_sha(sha))).collect();
  format!("{header}\n{}", lines.join("\n"))
}

pub(super) fn title(sha: &str, name: &str, outcome: Outcome) -> String {
  let verb = match outcome {
    | Outcome::Failure => "failed",
    | Outcome::Timeout => "timed out",
  };
  let place = if is_net_part(name) { "in hourly CI on main" } else { "on main" };
  let net = if is_net_part(name) { "#1786" } else { "#2219" };
  format!("ci: {name} {verb} {place} ({}, {net} net)", short_sha(sha))
}

pub(super) fn job_line(name: &str, outcome: Outcome) -> String {
  match outcome {
    | Outcome::Failure => format!("- {name}"),
    | Outcome::Timeout => format!("- {name} (timed out)"),
  }
}

pub(super) fn recovery_steps(line: Option<usize>, outcome: Outcome, name: &str) -> String {
  if DEPLOY_JOBS.contains(&name) {
    return deploy_recovery(name);
  }
  if outcome == Outcome::Timeout {
    return "- Inspect the timed-out job logs and execution limit so the job completes within budget in CI on `main`."
      .to_string();
  }
  if !is_net_part(name) {
    return "- Fix the root cause of the failure.\n- Add a check that stops such a change before it reaches `main`."
      .to_string();
  }
  if !SWITCHED_PARTS.contains(&quint_part(name)) {
    return [
      "- Fix the root cause of the failure.",
      "- If this is an `mbt` failure, investigate why PR `quint (mbt)` did not catch the regression and add a \
       check that catches it.",
    ]
    .join("\n");
  }
  let location = match line {
    | Some(num) => format!("line {num} of `{SWITCH_FILE}`"),
    | None => format!("the `MERGE_GROUP_SELECTIVE` line in `{SWITCH_FILE}`"),
  };
  [
    format!(
      "- Stop selective skipping first: open a PR setting {location} to `MERGE_GROUP_SELECTIVE = False`. That single \
       line makes merge groups run every Quint part again (as before #1786)."
    ),
    "- Fix the root cause of the failure.".to_string(),
    "- Add the missed input path to `SPEC_INPUTS` and add a test in `scripts/workflow_triggers_test.py`, then decide \
     whether to re-enable selective skipping."
      .to_string(),
  ]
  .join("\n")
}

/// A failed deployment names no origin pull request and no commit range: the latest commit of a
/// daily run is often not the cause, and the range is computed from the runs of `ci.yml`.
fn deploy_issue_body(input: &IssueBodyInput<'_>) -> String {
  let impact = if input.job.name == DEPLOY_BUILD_JOB {
    "This run published nothing, so `docs.fraktor.io` did not change.".to_string()
  } else {
    format!(
      "`docs.fraktor.io` can still show an older version. If the failure came after the upload, the new version can \
       already be online. {DEPLOYED_COMMIT} shows the commit that is online."
    )
  };
  format!(
    "# Trigger\nA `Docs deploy` run on `main` ({run_url}) failed in the following job.\n{line}\n\n# Reproduction \
     Steps\n1. Check out commit {sha}.\n2. Open the job in the run linked above and read its log. Do not run the \
     deployment by hand.\n\n# Expected Behavior\nEvery `Docs deploy` run on `main` publishes the site.\n\n# Actual \
     Behavior\nThe job listed above failed for commit {sha_short}.\n\n# Impact\n{impact}\n\n# Acceptance \
     Criteria\n{recovery}\n\n# Out of Scope\nNone.\n\n# Verification & Completion Evidence\nA new `Docs deploy` run \
     on `main` succeeds, and {DEPLOYED_COMMIT} shows the commit of that run.\n\n# Constraints\nDo not rename required \
     status checks.\n\n{receipt_line}",
    run_url = input.run_url,
    line = job_line(&input.job.name, input.job.outcome),
    sha = input.sha,
    sha_short = short_sha(input.sha),
    recovery = deploy_recovery(&input.job.name),
    receipt_line = receipt(input.run_url, &input.job.name, input.job.outcome),
  )
}

pub(super) fn issue_body(input: &IssueBodyInput<'_>) -> String {
  if DEPLOY_JOBS.contains(&input.job.name.as_str()) {
    return deploy_issue_body(input);
  }
  let origin = match input.pr {
    | Some(pr) => format!("#{pr}"),
    | None => "(could not parse PR number from commit subject)".to_string(),
  };
  let line = job_line(&input.job.name, input.job.outcome);
  let acceptance = recovery_steps(input.switch_line, input.job.outcome, &input.job.name);
  let sha_short = short_sha(input.sha);
  let receipt_line = receipt(input.run_url, &input.job.name, input.job.outcome);
  let (trigger, impact) = if is_net_part(&input.job.name) { QUINT_TEXT } else { MAIN_TEXT };
  format!(
    "# Trigger\nA CI run on `main` ({run_url}) failed in the following job. {trigger}\n{line}\n\n# Reproduction \
     Steps\n1. Check out commit {sha}.\n2. Open the failed job in the CI run linked above and run the failing step \
     command.\n\n# Expected Behavior\nAll jobs pass in CI on `main`.\n\n# Actual Behavior\nThe job listed above \
     failed. The PR for commit {sha_short} is {origin}.\n{commits}\n\n# Impact\n{impact}\n\n# Acceptance \
     Criteria\n{acceptance}\n\n# Out of Scope\nNone.\n\n# Verification & Completion Evidence\nThe job listed above \
     passes in CI on `main`.\n\n# Constraints\nDo not rename required status checks.\n\n{receipt_line}",
    run_url = input.run_url,
    sha = input.sha,
    commits = input.commits,
  )
}

pub(super) fn comment_body(input: &CommentInput<'_>) -> String {
  let line = job_line(&input.job.name, input.job.outcome);
  let steps = recovery_steps(input.switch_line, input.job.outcome, &input.job.name);
  let marker = receipt(input.run_url, &input.job.name, input.job.outcome);
  let run = if DEPLOY_JOBS.contains(&input.job.name.as_str()) { "`Docs deploy` run" } else { "CI run" };
  format!(
    "The following job failed on commit `{sha}` in [{run} {run_id} attempt {attempt}]({run_url}):\n\n{line}\n\n{steps}\n\n{marker}",
    sha = input.sha,
    run_id = input.run_id,
    attempt = input.attempt,
    run_url = input.run_url,
  )
}

/// `greens` holds one recovering run for each workflow that reported to the issue.
pub(super) fn recovery_comment(cause: &str, greens: &[&WorkflowRun]) -> String {
  let lines: Vec<String> =
    greens.iter().map(|run| format!("- `{}`: {} on commit `{}`", run.name, run.url, run.head_sha)).collect();
  format!(
    "`{cause}` passed again on `main`, in a run created after every failure reported here:\n\n{}\n\nClosing this \
     issue automatically (#2235). Reopen it if that run did not repeat the check that failed, for example because the \
     job reads only changed files.",
    lines.join("\n")
  )
}

pub(super) fn step_summary(attempt_url: &str, entries: &[SummaryEntry], complete: bool) -> String {
  if entries.is_empty() && complete {
    return format!("### Quint Net\n\nNo failure or timeout to report for {attempt_url}.\n");
  }
  let mut out = format!("### Quint Net\n\nRun attempt: {attempt_url}\n\n| Part | Outcome | Action |\n|---|---|---|\n");
  for entry in entries {
    let action = match &entry.status {
      | SummaryStatus::Opened(url) => format!("Opened {url}"),
      | SummaryStatus::Commented(url) => format!("Commented {url}"),
      | SummaryStatus::AlreadyReported => "Already reported".to_string(),
      | SummaryStatus::Failed(reason) => format!("Error: {reason}"),
    };
    out.push_str(&format!("| `{}` | {} | {} |\n", entry.job.name, entry.job.outcome.as_str(), action));
  }
  if !complete {
    out.push_str("\nSome checks or issue updates failed; see workflow logs.\n");
  }
  out
}
