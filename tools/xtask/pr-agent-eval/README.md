<!-- SPDX-License-Identifier: Apache-2.0 -->
# PR-Agent evaluation harness

English | [日本語](README.ja.md)

This harness measures a PR-Agent configuration on fixed pull requests, so a prompt or configuration change is accepted only when a number moves (#1118). You run it by hand on the dedicated runner. CI runs only its tests.

## Files

| File | Content |
|---|---|
| `manifest.json` | The frozen set. Tier 1 holds 17 merged pull requests whose reviewed commit is still the head: 14 noise PRs and the zero-finding controls #919, #971 and #986. Tier 2 holds the 6 pull requests you push to a private sandbox repository: #938, #939, #961, #973 and #977 at the commits that raised the five valid census findings, and #1048 at the commit Cursor Bugbot reviewed before its five accepted fixes, with those five defects as recall targets. Each entry has the reviewed commit and its merge base. |
| `labels.json` | The hand labels of the #1117 census: all 162 findings, keyed by PR, reviewed commit, path and line range, each with its class and evidence, one label per line. The frozen set uses 66 Tier 1 labels and 37 Tier 2 labels. |
| `arms.json` | The configuration arms. A0 is the `agent` job environment on `main` before #1117. A1 adds the #1117 instructions, A2 adds the ignore list, A3 removes repository context files, and A4 caps key issues at two. M1 runs the best arm with a stronger model. |

The runner is `pr-agent-eval` in the `xtask` crate. Its decision rules live in `pr-agent-eval-domain`, which `specs/pr_agent_eval.qnt` models and `tools/lean/PrAgentEval.lean` proves.

## Run an arm

1. Install the pinned client on the runner: `pr-agent==0.50.0`.
2. Export the runner settings: `OPENAI__API_BASE`, `CONFIG__MODEL` and `GITHUB__USER_TOKEN`. The token needs read access to this repository and to the sandbox repository. Export `OPENAI__KEY` when the endpoint needs a key. Otherwise the runner passes a placeholder. No arm can set it.
3. Push each Tier 2 entry to the sandbox repository: push `base` and `commit` as two branches and open a pull request from the second to the first. Write the pull request URLs into a file outside the repository, keyed by the original number:

   ```json
   {"938": "https://github.com/<owner>/<sandbox>/pull/1", "1048": "https://github.com/<owner>/<sandbox>/pull/6"}
   ```

4. Run each arm three times. Start with A0.

   ```sh
   cargo build --locked --manifest-path tools/xtask/Cargo.toml -p xtask --bin pr-agent-eval
   eval=tools/xtask/target/debug/pr-agent-eval
   for run in 1 2 3; do
     "$eval" run --arm A0 --run "$run" --out "$OUT" --sandbox "$SANDBOX_MAP"
   done
   ```

   For M1, set the model in `PR_AGENT_EVAL_M1_MODEL` and name the arm it builds on with `--best <arm>`. `--tier 1` or `--tier 2` runs one tier only. Set `PR_AGENT_EVAL_PYTHON` when `python3` is not the interpreter that has the client.

Each command writes `<out>/<arm>/run-<n>/<entry>.<command>.json`. A finished output is not run again, so you can rerun after a failure and only the failed commands run. The runner:

- Sets `CONFIG__PUBLISH_OUTPUT=false`, `PR_REVIEWER__PERSISTENT_FINDING_STATE=false` and `PR_REVIEWER__MAX_PREVIOUS_FINDINGS_CHARS=0` after the arm settings, so nothing is posted and an earlier PR-Agent comment cannot prime the prompt. An arm that sets any of the three is rejected.
- Removes every other `SECTION__KEY` variable inherited from your shell, so only the arm configures PR-Agent.
- Discards PR-Agent's stdout and stderr, and keeps only the model output from `--json-output`. It removes the endpoint, its host, the model name, the tokens, the sandbox repository and every URL outside github.com. If a secret is still present after that, the run stops and nothing is written.
- Prints only fixed messages such as `command_failed entry=t1-961 command=review`.

## Score and read the report

```sh
"$eval" score --out "$OUT" A0
"$eval" score --out "$OUT" --baseline A0 A1 A2 A3 A4
```

`score` writes `report.json` and `unlabelled.json` next to the runs of each arm and prints a summary. A finding takes the class of a label with the same text on overlapping lines of the same path. Otherwise it takes the class that all overlapping labels share. Any other finding is unlabelled. Label every finding in `unlabelled.json` by hand with the classes of #1117, append it to `labels.json` with its evidence, and score again. Later arms reuse those labels. Two consequences follow from this rule:

- A finding on the lines of a valid label is scored as valid, whatever it says. Check those findings by hand before you act on a `blocking` bar.
- In the frozen set, eight line ranges carry labels of different classes, and four of them hold a valid label. A finding there needs a hand label unless its text matches a label exactly. Until it has one, it counts as non-valid and the bar rejects the arm.

| Report field | Meaning |
|---|---|
| `runs` | Per run: findings, findings per PR, non-valid findings, pattern matches, findings on the control PRs, valid, false and unlabelled findings |
| `spread` | Maximum minus minimum across the three runs. The A0 spread is the noise floor |
| `precision` | valid / (valid + false) over the three runs, with the 95% Wilson interval |
| `false_rate`, `non_valid_share`, `pattern_share` | Shares of all findings, each with the 95% Wilson interval |
| `non_valid_per_pr` | Non-valid findings per PR per run |
| `recurrence`, `valid_recurrence` | How many of the three runs raised each labelled finding: same path, overlapping lines |
| `recall` | How many of the three runs raised each defect Cursor Bugbot found on #1048 at the Tier 2 commit |
| `bar` | `blocking`, or `rejected:<rule>` naming the first rule that failed |
| `adopted`, `halves` | Present with `--baseline`. See the decision rules |

"Valid" means `TP_UNIQUE` or `TP_OVERLAP`. "False" means `FP_FACTUAL` or `FP_REPO_CONVENTION`. "Non-valid" is every finding that is not valid, unlabelled ones included, so an unlabelled finding never makes an arm look better. The four non-finding patterns are the regular expressions of #1117.

## Decision rules

These rules were written before the first run.

- **Adoption.** An arm is adopted only if every labelled valid finding recurs in at least as many runs as in A0, and its mean non-valid count is lower than the A0 mean by more than the A0 spread.
- **Blocking bar.** PR-Agent output may become blocking again only when all of these hold on Tier 1 and Tier 2 together. Every finding is labelled. valid / (valid + false) is at least 50%. The lower bound of its 95% Wilson interval is above 30%. Non-valid findings per PR average at most 1. No finding matches a non-finding pattern.
- **Stop rule.** If no arm at least halves the A0 mean of non-valid findings, the summary prints `"automatic_runs": "off"` and automatic runs are turned off.

`pr-agent-eval census` recomputes the #1117 census from `labels.json`. The output is 5 of 162 valid (3.1%, 1.3% to 7.0%), 50 pattern matches, no valid finding among them, and a bar of `rejected:PrecisionBelowHalf`.
