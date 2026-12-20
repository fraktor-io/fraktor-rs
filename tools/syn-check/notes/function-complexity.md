# Function complexity

English | [日本語](function-complexity.ja.md)

Run `bash scripts/check_pr.sh` from the repository root. The local lint and
the `syn checker` steps in continuous integration run `bash scripts/syn_check.sh`.
The checker walks the workspace crates and examples and measures production
functions using the same calculator as `syn-check metrics`.

Set both limits and severities in [rules.json](../rules.json). The checker
builds this file into its binary, so a change to it takes effect when the
checker is rebuilt. The checker built at the base commit of a change judges the
candidate with the base `rules.json`: raising a limit or adding a key in the
same change does not loosen or break that check (#1873). `--ledger <path>` reads
another ledger for an external source tree or a test replay. It is refused with
exit status 2 whenever a scanned path or scanned file lies inside a checkout
that holds `tools/syn-check/rules.json`, including a scan from a directory above
that checkout.

```json
{
  "function-complexity": {
    "cyclomatic": { "limit": 15, "severity": "warn" },
    "cognitive": { "limit": 15, "severity": "warn" }
  }
}
```

Each score over its limit gets a diagnostic with the file, line, function,
metric, score, limit, and help. A function can produce two diagnostics. The
checker exits successfully when it reports warnings alone. Errors, unreadable
or unparsable files, and invalid or missing configuration fail the check.

The workspace lint reported this warning on main `bc554f2a`.

```text
crates/fraktor-actor-adaptor-std/src/dns/windows_ip_helper.rs:106:1: warning[function-complexity]: adapters cognitive 16, limit 15
  help: Extract independent decisions into named functions or use early returns to reduce nesting; rerun the structural check.
```

For cyclomatic complexity, move an independent decision into a named function.
For cognitive complexity, reduce nesting with early returns or separate a
nested decision into a named function. Rerun the lint and confirm both scores
are at or below 15. Follow the remaining production fixes in
[#1236](https://github.com/fraktor-io/fraktor-rs/issues/1236).
