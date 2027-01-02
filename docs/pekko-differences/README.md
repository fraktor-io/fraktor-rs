# Differences from Apache Pekko v2.0.0

English | [日本語](README.ja.md)

Record each difference from the [Pekko baseline](../baseline/README.md) in its own YAML file.

1. List every difference here.
2. Count temporary differences at two levels. Exclude only cases that observe the difference or still have `#[ignore]` from the ported case count. A node cannot be green if it contains any such case or if the feature it tests has a temporary difference. A difference in another node alone does not disqualify it (#1243). For a difference in internal structure, see [Managing `docs/pekko-differences/`](../guides/porting-and-design.md#8-managing-docspekko-differences).
3. Fix temporary differences before porting more features.
4. Before introducing a difference in a PR, open an issue and add the entry here.

The project adopted the first three rules on 2026-11-28 and clarified the two counting levels on 2026-12-06.

## File format

Keep only open temporary differences (`status: open`) and current differences such as environment constraints (`status: —`). To avoid conflicts between PRs, place each file directly in this directory instead of maintaining a single `docs/pekko-differences.md` (#1827). Names must match `[a-z0-9][a-z0-9-]*\.yaml`, for example `1511.yaml` or `336-no-std-catcher.yaml`.

```yaml
category: Temporary (to be brought back to upstream)
topic: Description of the difference
pekko_source: '`Actor.scala:123`'
current_behavior: Current fraktor behavior
issue: '#1234'
resolution_plan: Stage or PR that will restore compatibility
status: open
```

All seven fields are required strings. Only `pekko_source` and `resolution_plan` may be empty. For a temporary difference, start `category` with `Temporary` (older entries use `一時的`), set `status` to `open`, and give the issue as `#N`.

One more key is optional. Add `api_visible: false` to a current difference that nobody can observe through the public API. Without the key, a current difference counts as visible, so leave the key out when in doubt. The key takes no other value, and a temporary difference must not have it.

In an entry, "production code" means the code under `crates/` without tests and examples.

Delete the YAML file in the PR that resolves the difference. Git retains the history. The checker rejects status values that start with `closed`.

## Check and display entries

Check the file format and consistency with the porting ledger.

```sh
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- pekko-differences
```

Print a Markdown table sorted by issue number and filename.

```sh
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- pekko-differences --render
```
