# Known Gaps Ledger

English | [日本語](known-gaps.ja.md)

This ledger tracks medium- and minor-severity gaps as single-line entries without opening separate issues. Two rules apply to this file:

- Do not record behavioral differences from Apache Pekko here (those belong in [docs/pekko-differences/](pekko-differences/README.md)).
- Fix each entry in the next PR that touches the affected area.

## Entries

| Severity | Gap | Where Found | Fix Candidate |
|:---|:---|:---|:---|
| Minor | `test:aislop` does not run in CI; canonical tests run in `j5ik2o/ci`. `check:aislop` runs inside the required `check` job (`.github/workflows/ci.yml`). | `takt-dash` ops audit (20 pinned repositories, per owner request) | Do not add to CI (owner decision: do not expand scope) |
