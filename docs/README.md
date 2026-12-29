# Repository documentation

English | [日本語](README.ja.md)

Use `docs/` for the rules and records that contributors and CI use to check changes. The [documentation site](../website/docs/index.md) explains how to use and contribute to fraktor-rs. When a site page needs a rule, link to the guide that defines it.

## Where to record a change

| Change | Update |
|---|---|
| Coding, porting, review, or CI rule | [Developer guides](guides/README.md) and the [enforcement table](../AGENTS.md#rule-to-enforcement-mapping) |
| Upstream version or porting target | [Pekko baseline](baseline/README.md) and [porting ledger](../ledger/nodes.yaml). [Goal records](goals/) document individual porting tasks. |
| Behavior that differs from Pekko | [Pekko differences](pekko-differences/README.md), one YAML file per difference |
| Minor or medium gap unrelated to Pekko compatibility | [Known gaps](known-gaps.md) |
| Public API coverage or verification evidence | [Coverage ledger](verification/public-api-coverage.md), [verification threat model](verification/threat-model.md), and [verification files](verification/) |
| Design constraint or rationale | The relevant [design specification](design/) or guide. The [ledger schema draft](decisions/ledger-schema-draft.md) remains here while tooling depends on it. |

## What the site publishes

Under `website/docs/`, [common/](../website/docs/common/overview.md) explains shared concepts, [user/](../website/docs/user/getting-started.md) teaches application development, and [dev/](../website/docs/dev/contributing.md) walks contributors through their first change. The build excludes [wip/](../website/docs/wip/README.md) and the entire top-level `docs/` tree. [Crate status matrix](../website/docs/common/crate-status-matrix.md) is generated from this repository and shows the maturity, verification coverage, and runnable examples of each crate group. See the [documentation policy](../website/docs/dev/documentation-policy.md) for translation and publication steps.
