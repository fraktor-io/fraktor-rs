<!-- SPDX-License-Identifier: Apache-2.0 -->
# 順方向仕様

[English](README.md) | 日本語

> **クレートの場所。** `fraktor-config-*` のクレートは [`fraktor-io/config-rs`](https://github.com/fraktor-io/config-rs) へ移り、0.1.0 から crates.io で取得する。この文書が挙げる `crates/config/` 以下のパスと、`Config*` の Lean ターゲット、`config-*` の再生、`config_*` の仕様とファズターゲットは、そのリポジトリにある。

順方向仕様は、要求を Apache Pekko 以外の上流ライブラリへ結ぶ。いまの対象は `fraktor-config-*` 系（#974）で、上流は Lightbend `config` v1.4.9 である。Pekko v2.0.0 へ結ぶ逆方向の下書きは `specs/requirements/` に残す。領域と要求は [Config の順方向仕様の計画](../../docs/design/config-forward-specs.md) にあり、この木の置き場所は [Config の設計](../../docs/design/config-hocon-architecture.ja.md) の 9.3 節で決めている。

## 構成

領域ごとに `specs/forward/<domain>/` を 1 つ置き、次の 4 つのファイルを入れる。

| ファイル | 中身 |
|---|---|
| `srs.yaml` | `SRS-<CODE>-NNN` の要求。`000` は根の要求。 |
| `ears.yaml` | `EARS-<CODE>-NNN` の文。親の SRS と `specs/requirements/ears-patterns.yaml` の型を 1 つずつ持ち、方言は `en` だけ。 |
| `scenarios.feature` | `# language: en` の見出しの下の `@SCN-<CODE>-NNN` のシナリオ。EARS の ID と状態 1 つをタグに持つ。 |
| `links.yaml` | `upstream` の塊と、各シナリオと負の対照の結び。 |

## 状態

どのシナリオも状態のタグをちょうど 1 つ持つ。`@status:forward-draft` はそのシナリオを足すスライスが開いている間の状態で、`@status:reviewed` はそのスライスがすべての結びを緑にしてマージされた後の状態である。状態のタグが無いシナリオ、2 つあるシナリオ、`@status:reverse-draft` のシナリオ、ほかの語のシナリオは通らない。

## 上流の参照

`upstream_sources` の各項目は次の 4 つの形のどれかを取り、どれも固定のタグ `@v1.4.9` で終わる。

| 形 | 部分 | 例 |
|---|---|---|
| `HOCON.md#<anchor>@v1.4.9` | `<anchor>` は `HOCON.md` の GitHub の見出しのアンカーで、ASCII の小文字、数字、`-`、`_` の 1 文字以上。 | `HOCON.md#self-referential-substitutions@v1.4.9` |
| `README.md#<anchor>@v1.4.9` | `<anchor>` は Lightbend `config` の `README.md` の GitHub の見出しのアンカーで、ASCII の小文字、数字、`-`、`_` の 1 文字以上。 | `README.md#optional-system-or-env-variable-overrides@v1.4.9` |
| `<Suite>.scala::<case>@v1.4.9` | `<Suite>` は `config/src/test/scala/com/typesafe/config/impl/` のテストスイートの名前で、ASCII の大文字 1 つに ASCII の英字、数字、`_` が続く。`<case>` はテストケースの名前で、ASCII の英字か `_` に ASCII の英字、数字、`_` が続く。 | `ConfigSubstitutionTest.scala::substSelfReference@v1.4.9` |
| `config/src/test/resources/<path>@v1.4.9` | `<path>` は ASCII の英字、数字、`-`、`_`、`.` から成る 1 つ以上の `/` 区切りセグメント（`.` や `..` は不可）。 | `config/src/test/resources/equiv05/original.conf@v1.4.9` |

参照は行番号もトラバーサル経路も持たない。通らない参照は、壊れた部分を名指しする。形が分からない、タグが無いか違う、アンカーが悪い、スイートが悪い、ケースが悪い、リソース経路が悪い、のどれかである。

## `links.yaml`

```yaml
domain: config_resolution
domain_code: CRES
upstream:
  name: lightbend-config
  tag: v1.4.9
  license: Apache-2.0
quint:
  specs:
    - spec: crates/config/kernel/specs/config_resolution.qnt
      model_internal: [init, step]
scenarios:
  SCN-CRES-004:
    quint_runs: [selfReferenceSeesPriorValue]
    quint_invariants: [selfRefReadsBelow]
    mbt_replays: [mbt-replays/config-resolution.json]
    rust_tests: [crates/config/kernel/tests/resolution_test.rs::self_reference_appends_to_prior_value]
    lean_theorems: [ConfigResolve.window_excludes_current]
    fuzz_targets: [config_resolve]
    upstream_sources:
      - HOCON.md#self-referential-substitutions@v1.4.9
      - ConfigSubstitutionTest.scala::substSelfReference@v1.4.9
negative_control_runs:
  - run: selfReferenceReadsCurrentValue
    breaks: [selfRefReadsBelow]
    ears: [EARS-CRES-006]
```

シナリオの結びは全域である。`scenarios.feature` のどのシナリオにも `scenarios` の項目があり、どの項目も `scenarios.feature` のシナリオを指す。どの項目も `quint_runs` か `quint_excluded_reason` を持つ。純粋な関数だけの領域には `.qnt` が無いので、その項目はどれも `quint_excluded_reason: pure function; covered by Lean target <Name> and conformance tests` を持つ。資源の上限のような fraktor 独自の要求には上流のケースが無く、`upstream_sources` を空にする。

## 検査

上の規則は `tools/xtask/forward-trace-domain` の純粋な判定である。Lean のターゲット `ForwardTrace` が、その判定について `observe_status_*`、`status_closed_set`、`upstream_ref_well_formed`、`scenario_links_total` を証明する。この木に規則を当てる `xtask forward-trace` コマンド（#1002）は `.github/workflows/requirements-trace.yml` で実行される。
