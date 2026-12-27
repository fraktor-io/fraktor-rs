# MBT 定義基準（案 B）・`mbt-replays` 拡張スキーマ・構造品質厳守ゲート設計

[English](./mbt-definition-and-gate.md) | 日本語

> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

- 関連 Issue: 親 legacy-2173、段 1 legacy-2174、段 2 legacy-2175、段 3 legacy-2176、合流先 legacy-2163・legacy-2164
- 位置づけ: 本リポジトリにおける Model-Based Testing（MBT）の定義基準、拡張スキーマ、および構造品質厳守ゲート `scripts/check_mbt_gate.py` の正本。

## 1. 案 B：Lean 4 と MBT のレイヤ別住み分け

形式検証と MBT の責務をアーキテクチャ層ごとに明確に分離する。

| `layer` 値 | 対象クレート | Lean 4 定理証明 | Quint `.qnt` ＋ MBT | 備考 |
|---|---|---|---|---|
| `domain` | `fraktor-actor-kernel-domain`（および将来の `*-domain`） | **必須** | 任意（状態遷移を持つモデルのみ併用可） | 状態遷移のない値オブジェクトには MBT を強制しない |
| `runtime` | `fraktor-actor-kernel`, `fraktor-actor`, `fraktor-actor-typed`, `fraktor-actor-port`, `fraktor-testkit`, `fraktor-testkit-typed`, `tools/no-std-reentry-verify` | 純粋判定は切り出して必須 | **必須** | ランタイム挙動・並行・再入・ライフサイクルの主対象 |
| `io-adaptor` | `fraktor-actor-adaptor-std`, `fraktor-actor-adaptor-tokio` | 純粋計算のみ対象 | **必須**（状態・並行プリミティブを持つ全ファイル） | 自由記述の除外表を置かず、ソース構造で機械判定する（第 4 節） |

後方互換シム、無言の既得権凍結（サイレントな grandfathering）、恒久例外リスト、`docs/migration.md`、および `syn-check: allow` はすべて禁止する。既存負債の消化中にやむを得ず設ける一時的な凍結機構は、毎回の実行で項目ごとの `warning[...]` 診断と GitHub Actions の `::warning::` アノテーションを継続出力し、残件が 0 に達したら必ず削除する。

## 2. 本物の MBT の成立条件（5 原則）

本リポジトリで「MBT」として認めるテストは、以下の 5 原則をすべて満たさなければならない。

1. **本番実装の直接駆動**:
   - テストファイルは `target_crate`（または自クレートの `crate::`）の本番型・公開 API を直接 import して駆動する。テスト内偽実装だけで完結するモデルは MBT とみなさない（違反コード: `NO_PRODUCTION_CRATE_IMPORT`）。
2. **毎ステップの状態照合**:
   - トレースの各ステップ（`quint_connect::Driver` 実装、または `for` / `while` によるステップ反復）で、実装の観察状態とモデル状態を照合する。最終状態のみを比較する単発テストは禁止する（違反コード: `MISSING_STEP_VERIFICATION`）。
3. **全アクション網羅と握り潰し禁止**:
   - `.qnt` のアクション分岐で未知アクションを `_ => {}` / `_ => Ok(())` / `_ => continue` で握り潰さない。未対応アクションは必ず `panic!` / `unreachable!` / `Err(...)` で落とす（違反コード: `SWALLOWED_ACTION_WILDCARD`）。
4. **負の対照の必須化**:
   - すべての正の再生（`role: "positive"`）は、壊した実装または変異モデルを退ける負の対照再生（`role: "negative"`）を 1 件以上 `negative_controls` に紐付け、同一 `spec` 上で CI に選択されること（違反コード: `MISSING_NEGATIVE_CONTROL`、`INVALID_NEGATIVE_CONTROL_REF`）。
5. **1:1 接続とゴミ禁止**:
   - 実行可能な `.qnt` はすべて `crates/*/specs/*.qnt` または `tools/*/specs/*.qnt` に配置し（`docs/` 配下への散在は禁止: `STRAY_QNT_LOCATION`）、`mbt-replays/*.json` および `quint-verify/*.json` に登録する（`UNREGISTERED_QNT`）。証明の部分（4.3 節）は `quint-verify` の登録だけでよい。
   - すべての実 MBT / 再生テストファイル（`*_mbt_test.rs` / `*_replay_test.rs` 等）は `mbt-replays/*.json` に登録する（`UNREGISTERED_MBT_FILE`）。
   - 死んだ登録（存在しない `.qnt`・`source`・`fixture`・`generator`・テスト関数名・`ledger/mbt-targets/*.json` の `run`）と同一テスト関数の重複登録を禁止する（`DEAD_REGISTRATION`、`DUPLICATE_REPLAY_TEST`）。

## 3. `mbt-replays/*.json` 拡張スキーマ

旧スキーマを許容する互換シムは置かない。各ファイル `mbt-replays/<id>.json` は以下のスキーマに従う。

```json
{
  "spec": "crates/actor/kernel/specs/interface/bounded_stash_contract.qnt",
  "source": "crates/actor/bundle/tests/bounded_stash_mbt_test.rs",
  "layer": "runtime",
  "target_crate": "fraktor-actor-kernel",
  "role": "positive",
  "mode": "fixture",
  "negative_controls": ["bounded-stash-mutants"],
  "package": "fraktor-actor",
  "target": "bounded_stash_mbt_test",
  "test": "bounded_stash_replays_selected_runs",
  "job": "check",
  "step": "cargo test",
  "fixture": "crates/actor/bundle/tests/bounded_stash_traces.json",
  "generator": "scripts/quint_run_fixtures.py"
}
```

| フィールド | 型 | 必須条件 | 検証規則 |
|---|---|---|---|
| `spec` | `string` | 必須 | 実在する `crates/*/specs/*.qnt` または `tools/*/specs/*.qnt`（`docs/` 配下は禁止） |
| `source` | `string` | 必須 | 実在する `.rs` ファイル |
| `layer` | `string` | 必須 | `"runtime"` / `"io-adaptor"` / `"domain"` のみ許可（違反: `INVALID_LAYER`） |
| `target_crate` | `string` | 必須 | ワークスペースクレート名または `tools/*` パッケージ名と一致し、`layer` と整合する（違反: `LAYER_CRATE_MISMATCH`） |
| `role` | `string` | 必須 | `"positive"` または `"negative"` |
| `mode` | `string` | 必須 | `"quint-connect"`（新規登録の標準、#2158）または `"fixture"`（`mbt-replays/frozen-fixtures.lock` の凍結済み既存登録、または承認済み例外のみ） |
| `fixture_exception_kind` | `string` | 凍結外の `mode == "fixture"` 時に必須 | `"simulation"`・`"cli-replay"`・`"negative-control"` のみ許可。`mode == "quint-connect"` では禁止（#2158） |
| `fixture_exception_reason` | `string` | `fixture_exception_kind` と併用必須 | `quint-connect` で表現できない理由の非空 1 行文字列。`docs/verification/mbt-fixture-exceptions.md` と 1 対 1 一致必須（#2158） |
| `negative_controls` | `string[]` | `role == "positive"` 時に必須（非空） | 各要素が `mbt-replays/<id>.json` に実在し、`role == "negative"` かつ同一 `spec` であること（違反: `MISSING_NEGATIVE_CONTROL` / `INVALID_NEGATIVE_CONTROL_REF`） |
| `package` / `manifest` | `string` | どちらか一方必須 | 既存 `scripts/mbt_test_selection.py` と同一 |
| `target`, `test`, `job`, `step` | `string` | 必須 | `(package\|manifest, target, test)` の組は全 `mbt-replays/*.json` で一意（違反: `DUPLICATE_REPLAY_TEST`）。`test` 関数名は `source` 内に実在すること（違反: `DEAD_REGISTRATION`） |
| `fixture` / `fixtures` | `string` / `string[]` | `mode == "fixture"` 時に必須 | 指定パスがすべて実在すること（単一なら `fixture`、複数なら非空配列 `fixtures`） |
| `generator` | `string` | `mode == "fixture"` 時に必須 | 実在する生成スクリプトパス |
| `target_files` | `string[]` | 任意 | この再生がカバーする本番ソースファイルの明示一覧（主に `io-adaptor` 層で対象ファイルとの紐付けを明示する際に使用。全パスが実在すること） |
| `excluded_runs` | `object` | 任意 | 値は空でない理由文字列 |
| `fidelity` | `object` | 任意 | `operations` と `comparators` は非空の名前配列で、それぞれ再生ソース内で呼ばれる操作と関数の名前を指す。登録された正の再生と紐付くすべての負の対照は、宣言した全操作・全比較関数に到達すること。各比較関数は観測値を比較して差があれば逸脱し、各負の対照は同じ呼び出しを通じて具体的な逸脱を表明すること（`REPLAY_OPERATION_NOT_REACHED`、`REPLAY_COMPARATOR_NOT_REACHED`、`REPLAY_COMPARISON_MISSING`、`NEGATIVE_CONTROL_MISSING_DIVERGENCE`）。 |

### `layer` と `target_crate` の整合規則

- `layer == "domain"`: `target_crate` は `fraktor-actor-*-domain`（例: `fraktor-actor-kernel-domain`）でなければならない。
- `layer == "io-adaptor"`: `target_crate` は `fraktor-actor-adaptor-*`（例: `fraktor-actor-adaptor-std`, `fraktor-actor-adaptor-tokio`）でなければならない。
- `layer == "runtime"`: `target_crate` は上記 `domain`・`io-adaptor` に該当しない実在クレートまたは `tools/*` パッケージでなければならない。

## 4. 除外許容の厳格条件（構造検証・機械判定）

### 4.1 `io-adaptor` 層の構造検証（自由記述の除外表を禁止）

`crates/actor/adaptor-std/src/` および `crates/actor/adaptor-tokio/src/` 配下の非テスト本番 `.rs` ファイルについて、自由記述の除外リストは設けない。ゲートはコメントおよび `#[cfg(test)]` ブロックを除いたコード本体を走査し、以下の状態・並行プリミティブのいずれかを含むファイルを **MBT 必須ファイル** として機械判定する。

- 同期・待機・通知: `Mutex`, `Condvar`, `Notify`, `Waker`, `thread::park`, `park_timeout`
- アトミック操作: `Atomic*`（`AtomicBool`, `AtomicU8`, `AtomicU64`, `AtomicUsize` 等）
- スレッド・並行タスク・チャネル: `thread::spawn`, `spawn_blocking`, `mpsc`
- 可変キュー・ヒープ・スレッドローカル状態: `BinaryHeap`, `VecDeque`, `thread_local!`
- リソース解放ライフサイクル: `impl Drop`（`core::ops::Drop`、`std::ops::Drop`、ジェネリック引数付きの実装も含む）

これらのプリミティブを含むファイルが、登録済み `layer: "io-adaptor"`（`role: "positive"`）の MBT 再生によってカバーされていない場合、構造逸脱（`IO_ADAPTOR_UNCOVERED_STATEFUL_FILE`）として落とす。

カバーの成立は、該当 `target_crate` の登録済み `layer: "io-adaptor"` 正の再生エントリのいずれかが次のいずれかを満たすことで機械判定する。

1. `target_files` に該当本番ファイルパスを明示している。
2. 再生テスト `source` のファイル名ステムが `<本番ファイルステム>_mbt_test` または `<本番ファイルステム>_replay_test` に一致する。
3. 再生テスト `source` が、該当本番ファイルで定義された `pub` / `pub(crate)` 型または関数を参照している。

`--io-adaptor` では、同一クレートの複数ファイルに同じステムや公開識別子がある場合、その名前だけではカバーと判定しない。曖昧な名前のファイルは `target_files` で明示できる。

逆に、上記プリミティブを一切持たないファイル（モジュール宣言・re-export のみ、エラー型定義のみ、ステートレスな薄いファクトリ・純粋計算・OS FFI のみ）は自動的に MBT 対象外となる。

### 4.2 ライブラリ `.qnt` の機械判定

- **ライブラリ `.qnt`**:
  - 雑なファイル名除外リストではなく、次の 2 条件を **両方** 満たす `.qnt` だけをライブラリ `.qnt` と機械判定する。
    1. 他の `.qnt` ファイルから `import ... from "..."` で参照されている。
    2. 自身のファイル内に `run` 定義も `action` 定義も持たない（純粋な型・関数・定数ライブラリである）。
  - 逆に、他から `import` されていても自身に `action` や `run` を持つ `.qnt`（例: `mailbox_selection.qnt`）は実行可能仕様として扱い、登録を必須とする。
- **ツール入力の除外は無い**:
  - `scripts/` の専用スクリプトが読む `.qnt` も、`mbt-replays` と `quint-verify` への登録が要る。`scripts/condition_one_clones_sections.py` と `scripts/condition_one_coverage.py` が読む `crates/actor/kernel/specs/impl/condition_one_clones_impl.qnt` には、呼び出し単位の再生がある（#1158）。手順ごとの複製数の比較は #1291 で扱う。

### 4.3 1 ステップ帰納法の証明の部分（`proof_part_of`）

1 回の `quint verify` に収まらない 1 ステップ帰納法は、部分に分けられる。部分はそれぞれ 1 つの `.qnt` ファイルで、親の規則を満たす配置の一部から始め、親のアクションの一部を 1 ステップだけ進める。新しい振る舞いを足さないので、部分だけで再生するものはない。`quint-verify/<stem>.json` の登録に、再生済みの親モデルを書く。

```json
{
  "spec": "crates/actor/adaptor-std/specs/impl/example_push_impl.qnt",
  "main": "example_push_impl",
  "invariant": "invariant",
  "max_steps": 1,
  "timeout_sec": 120,
  "full_max_steps": 1,
  "full_timeout_sec": 120,
  "proof_part_of": "crates/actor/adaptor-std/specs/impl/example_impl.qnt"
}
```

`scripts/check_mbt_gate_proof_parts.py` は、次をすべて満たす仕様に限り、`mbt-replays/*.json` の登録を免除する。

1. `proof_part_of` が、自分以外の実在する `.qnt` ファイルのパスである。`max_steps` は `1` で、`full_max_steps` があればそれも `1` である。
2. 部分が親を直接 import している。
3. 親が `quint-verify/` に登録され、親自身は証明の部分ではなく、負の対照を備えた有効な `quint-connect` の正の再生を持つ。`fixture` の再生は数えない。
4. 部分が `var` も `run` も宣言せず、親が import していない状態変数を import しない。状態は親のものだけである。

1 つでも満たさなければ、ゲートはその違反コード（第 5 節の 21〜29）を報告する。免除もされないので、`UNREGISTERED_QNT` も併せて報告する。規則は両方のモードで同じである。`--io-adaptor` は、2 つのアダプタークレートの下にある部分だけを報告する。部分を合わせると親のすべてのアクションと配置を覆うかどうかは、ゲートでは検査しない。レビューで確かめる。

スクリプトは、登録とファイルを読むことと、診断を表示することだけを受け持つ。規則は `check_domain::proof_part` にあり、`proof_part_of` を持つ登録があるときに、スクリプトが `xtask mbt-proof-part` を通して呼ぶ。`tools/lean/tooling/ProofPart.lean` は、4 つの条件がすべて成り立つときに限って部分が免除されることと、規則が破られているときに限ってその違反が報告されることを証明する。

`mbt_registry.py quint-manifest` は、`veil` と同じく `proof_part_of` をそのまま渡す。検証アクションは、知っているキーだけを読む。

## 5. 厳守ゲート `scripts/check_mbt_gate.py` と違反コード一覧

ゲート本体は `scripts/check_mbt_gate.py` に実装し、以下の違反コードを検出する（第 7 節の規則は同節に挙げる）。違反が 1 件でもあれば標準エラーへ `[<CODE>] <path>: <detail>` 形式で出力し、終了コード `1` で終了する。

| # | 違反コード | 検出内容 |
|---|---|---|
| 1 | `INVALID_LAYER` | `layer` が欠落、または `runtime` / `io-adaptor` / `domain` 以外の値 |
| 2 | `LAYER_CRATE_MISMATCH` | `target_crate` が実在クレートでない、または `layer` と不整合 |
| 3 | `MISSING_NEGATIVE_CONTROL` | `role: "positive"` なのに `negative_controls` が欠落または空 |
| 4 | `INVALID_NEGATIVE_CONTROL_REF` | `negative_controls` の参照先が未存在、`role != "negative"`、または `spec` 不一致 |
| 5 | `DEAD_REGISTRATION` | `mbt-replays` の `spec`/`source`/`fixture`/`fixtures`/`generator`/`test` 関数、`quint-verify` の `spec`、`ledger/mbt-targets` の `spec`/`replay`/`run` が実在しない |
| 6 | `DUPLICATE_REPLAY_TEST` | `(package\|manifest, target, test)` の組が複数の `mbt-replays/*.json` で重複 |
| 7 | `UNREGISTERED_MBT_FILE` | テスト関数を持つ `*mbt*.rs` / `*_replay_test.rs` が `mbt-replays/*.json` に未登録 |
| 8 | `UNREGISTERED_QNT` | 実行可能 `.qnt`（ライブラリ `.qnt` を除く）が `mbt-replays` または `quint-verify` に未登録 |
| 9 | `STRAY_QNT_LOCATION` | `docs/` 配下など `crates/*/specs/`・`tools/*/specs/` 外に配置された `.qnt` |
| 10 | `NO_PRODUCTION_CRATE_IMPORT` | 登録済み MBT テスト `source` が `crate::` または `fraktor_*` 本番クレートを一切 import しない |
| 11 | `SWALLOWED_ACTION_WILDCARD` | 登録済み MBT テスト `source` 内に未知アクションを握り潰す `_ => {}` / `_ => Ok(())` / `_ => continue` がある |
| 12 | `MISSING_STEP_VERIFICATION` | 登録済み MBT テスト `source` に `Driver` 実装もステップ反復（`for` / `while`）も存在しない |
| 13 | `IO_ADAPTOR_UNCOVERED_STATEFUL_FILE` | `adaptor-std` / `adaptor-tokio` 配下で状態・並行プリミティブを持つ本番 `.rs` が `io-adaptor` MBT に未登録 |
| 14 | `INVALID_SCHEMA` | `role` / `mode` の欠落・未知値、`package` と `manifest` の排他違反、または必須文字列フィールド（`spec`/`source`/`target`/`test`/`job`/`step`）の欠落・空文字 |
| 15 | `SPEC_WITHOUT_POSITIVE_REPLAY` | 既定モードでは全再生登録で、対象の仕様に負の対照しかないと違反。`--io-adaptor` では対象の再生登録を調べ、負の対照がある仕様の正の再生に `layer: "io-adaptor"` を求める。共有仕様の runtime の正の再生は、このモードの正の再生に数えない |
| 16 | `TARGET_REPLAY_SPEC_MISMATCH` | `--io-adaptor` の対象になった `ledger/mbt-targets` の `spec` と、指定された再生の `spec` が一致しない |
| 17 | `REPLAY_OPERATION_NOT_REACHED` | 選択された `fidelity` 登録または紐付く負の対照が、宣言した操作に到達しない |
| 18 | `REPLAY_COMPARATOR_NOT_REACHED` | 選択された `fidelity` 登録または紐付く負の対照が、宣言した比較関数に到達しない |
| 19 | `REPLAY_COMPARISON_MISSING` | 宣言した比較関数が観測値を比較して差で逸脱しない |
| 20 | `NEGATIVE_CONTROL_MISSING_DIVERGENCE` | 紐付く負の対照が、宣言した呼び出しと比較関数を通じて具体的な逸脱を表明しない |
| 21 | `PROOF_PART_INVALID_PARENT` | `proof_part_of` が文字列でない、空、正規化されたリポジトリ相対の `.qnt` パスでない（絶対パスや `..`）、または指すファイルが存在しない |
| 22 | `PROOF_PART_SELF_REFERENCE` | `proof_part_of` が自分自身の仕様を指す |
| 23 | `PROOF_PART_NOT_ONE_STEP` | `max_steps` が欠落しているか整数の `1` でない、または `full_max_steps` があって `1` でない |
| 24 | `PROOF_PART_PARENT_NOT_IMPORTED` | 部分が親を直接 import していない |
| 25 | `PROOF_PART_PARENT_NOT_REGISTERED` | 親が `quint-verify` に登録されていない |
| 26 | `PROOF_PART_CHAINED` | 親自身が `proof_part_of` を宣言している |
| 27 | `PROOF_PART_PARENT_WITHOUT_REPLAY` | 親に、スキーマ・層・ファイル・`negative_controls` の規則を満たす `role: "positive"` かつ `mode: "quint-connect"` の登録がない |
| 28 | `PROOF_PART_DECLARES_STATE` | 部分が `var` を宣言している、または `var` を持つ `.qnt` のうち親が（間接的にも）import していないものを import している |
| 29 | `PROOF_PART_DECLARES_RUN` | 部分が `run` を宣言している |
| 30 | `PROOF_PART_VERDICT_FAILED` | `xtask mbt-proof-part` が判定を返さなかった。このとき、どの部分も免除しない |

`fidelity` の規則は Rust の xtask コマンド `mbt-fidelity` にある（#1641）。`scripts/check_mbt_gate.py` は選択した登録が `fidelity` オブジェクトを宣言しているときだけこれを実行し、`--io-adaptor` では同じ層選択を保つ。`quint-connect` 方式の登録では、再生ソースと同じ場所にある再生の補助ファイル `mbt_support_test.rs` もたどる。`run_test` の呼び出しは、ライブラリがコードを動かして比較するときに呼ぶ `step`、`from_driver`、`eq` に到達するとみなし、`assert_rejects_mutants` に渡す `Mutant` は `diverges` に書いた逸脱を表明するとみなす。ただし、`run_test` を呼ぶ関数の結果が `diverges` の `Err` に等しいことを、補助関数が表明している場合に限る。その他の登録はまだこの規則で検査しない（操作レベルの試作は #1570 に残す）。

## 6. 段階適用（段 1 → 段 2 → 段 3）

- **段 1**: 本定義文書・`scripts/check_mbt_gate.py`・Fail-First 負の対照単体テスト `scripts/check_mbt_gate_test.py` を導入し、`scripts/select_fast_gates.py` 経由で `check_fast_gates.sh` における単体テスト実行を必須化する。
- **段 2**: 既存レジストリのゴミ一掃（死んだ登録・重複・`docs/design` `.qnt`・未登録 30 ファイル）および全 `mbt-replays/*.json` の拡張スキーマ一括移行を実施し、`scripts/check_fast_gates.sh` での `scripts/check_mbt_gate.py` 常時実行を有効化する。
- **段 3**: `adaptor-tokio` / `adaptor-std` の状態・並行プリミティブを持つ全ファイルに `layer: "io-adaptor"` の Quint 仕様・MBT・負の対照を整備する。`scripts/check_fast_gates.sh` で `scripts/check_mbt_gate.py --io-adaptor` を常時実行し、`io-adaptor` 層の違反を 0 件にする。
- **#1225**　CI は通常の差分でも文書だけの差分（`--docs-only`）でも `scripts/check_fast_gates.sh` を実行する。どちらでも `scripts/check_mbt_gate.py` を全層で実行し、さらに `--io-adaptor` 付きで実行する。xtask への移行（#1226）まで io-adaptor 固有の規則を維持するためである。`xtask check-workflows` は `workflows_domain::runs_both_modes` で各インタプリタの 2 行を検査する。モデルは `tools/xtask/specs/mbt_gate_layers.qnt`、証明は `tools/lean/tooling/WorkflowsPolicy.lean`、再生試験は `tools/xtask/tests/mbt_gate_layers_mbt.rs` にある。

`--io-adaptor` は該当層の再生と参照先の負の対照、両アダプタ配下の `.qnt`・MBT・状態ファイル、およびそれらを指す `quint-verify/`・`ledger/mbt-targets/` の登録を検査する。legacy-2574 で移設予定の `crates/actor/bundle/specs/` の Tokio 仕様 6 本は、再生登録の有無にかかわらず対象に含める。

登録 3 ディレクトリの JSON 構文と、各ファイルの最上位がオブジェクトであることは両モードで調べる。台帳の参照先の実在と、対象層の再生が使う試験の重複は、全再生登録に照らして確認する。共有仕様に対する runtime の再生も、台帳が指定した仕様を再生するなら有効とする。

## 7. トレース読み込みと負の対照の規則

第 2 節の原則 2・4 を、登録の宣言ではなく MBT ソースの中身で確かめる規則を `scripts/check_mbt_gate_traces.py` に置く。既定の `python3 scripts/check_mbt_gate.py` に含まれ、`--trace-rules` を付けるとこの規則だけを流す。

| 違反コード | 検出内容 |
|---|---|
| `TRACE_NOT_LOADED` | `mbt-replays/*.json` の再生について、`source` が無い、または登録の `test` が source の関数として解決できない（マクロの本体の中など。ファイル全体では代えない）、または登録の `test` から呼ぶ関数と定数のどこでも、登録の `fixture`/`fixtures` を `include_str!`・`read_to_string`・`fs::read`・`File::open` の引数として読んでいない。引数は Rust のリテラルを復号し、定数と `use ... as` の別名をたどり、パスを解決して登録のパスと比べる（ファイル名だけでは比べない。負の対照の `NEGATIVE_CONTROL_MISSING_TRACE` と同じ読み方）。`mode: quint-connect` の再生（fixture を持たない）は、`.json` の読み込みでは代えられず、登録の test から quint-connect の runner（`run_test`・`run_mbt` などの補助）を呼ばず、登録の test 自身に `#[quint_run]`/`#[quint_test]`（`use ... as` の別名を解決した名前で見る）も無い。文字列や未使用の import の `quint_connect` は数えない |
| `MBT_FILE_WITHOUT_TRACE` | テスト関数を持つ `*mbt*.rs` / `*_replay_test.rs` が、関数か定数のどこにも `.json` を引数にした `include_str!`・ファイル読み込みを持たず、quint-connect の runner の呼び出しも `#[quint_run]`/`#[quint_test]` も無い（登録の有無を問わない。引数の読み方は `TRACE_NOT_LOADED` と同じ） |
| `SPEC_WITHOUT_NEGATIVE_CONTROL` | 負でない再生を持つ `spec` に、`role: "negative"` の再生が無い。`negative_controls` に名指されるだけでは数えない（正の再生が自分や別の正の再生を名指して通るのを防ぐ） |

トレース規則の違反はすべてゲートを落とす。トレース規則にはベースライン・許可リスト・除外リストは無い。`scripts/mbt-trace-gate-baseline.json` とその読み込みは、行が無くなった時点で削除した（#1225）。

負の対照が正の再生と同じ fixture を読むことは違反にしない。壊した実装で正のトレースを再生して食い違いを確かめる形（例：`tokio-*-controls`）は正当な負の対照である。

`scripts/check_mbt_gate_traces_test.py` が合成リポジトリでの Fail-First（トレースを読まない MBT の追加、fixture の読み込みの削除、コメントだけの言及、負の対照の削除・正への付け替え、置き直したベースラインのファイルが違反を許さないこと）と、実リポジトリで違反が 0 件であることを確かめる。後者は fast gates の python ゲートで毎回流れる。

`--io-adaptor` はこの節の診断を対象の再生・仕様・アダプタ配下のファイルに絞る。全層のトレース検査は `scripts/check_mbt_gate_traces_test.py` と `--trace-rules` が担う。

## 8. `quint-connect` 標準化・既存 fixture 凍結・例外ポリシー（#2158）

新規の MBT 登録は `"mode": "quint-connect"` を標準とし、静的な JSON fixture を事前コミットするのではなく、試験実行時に Quint 仕様から ITF トレースを生成して再生する。

この方針は `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-replay-policy` により毎回の差分で機械強制する（`scripts/check_fast_gates.sh` に配線し、`xtask check-workflows` で確認。負の対照は `tools/xtask/tests/replay_policy.rs`）。

- **厳密非増加の凍結ロック（`mbt-replays/frozen-fixtures.lock`）と毎回の継続警告**：後方互換シムや無言の既得権凍結は禁止する。`main` 上の既存 `"mode": "fixture"` 登録を消化するあいだ、`mbt-replays/frozen-fixtures.lock` は厳密非増加とし、base コミットに対して新規行を追加することは禁止し、登録を削除したとき・`"mode": "quint-connect"` へ移行したとき・承認済み例外へ切り替えたときは即座にロックから削除する（`LOCK_GREW`・`STALE_LOCK_ENTRY`・`UNAPPROVED_FIXTURE`）。負債が残るあいだ、`xtask mbt-replay-policy` は通過時も含めて毎回、凍結行ごとに `warning[legacy-fixture-compat]` と `tools/syn-check` 形式の集計を標準エラーへ出力し、`GITHUB_ACTIONS=true` では GitHub Actions の `::warning::` アノテーションも出力して負債の埋没を防ぐ。残件が 0 に達した状態でロックファイルが残っていれば `warning[empty-legacy-compat-lock]`（および GitHub Actions `::warning::`）を出し続け、ロックファイル削除と凍結機構の廃止まで警告する。
- **変更時移行（migrate-on-touch）**：凍結中の登録が参照する `fixture` / `fixtures` JSON ファイルを変更した場合、または凍結中の登録の意味フィールド（`spec`・`test`・`mode`・`fixture`/`fixtures`・`generator`）を変更した場合、`"mode": "quint-connect"` へ移行して `frozen-fixtures.lock` から外すか、承認済み例外として明示登録するまでゲートを落とす（`FROZEN_FIXTURE_TOUCHED`・`FROZEN_REGISTRATION_TOUCHED`）。ただし `crates/` 配下のワークスペースクレートが `[package].name` を変えずにディレクトリを移動した場合（base 側の `git ls-tree` + `Cargo.toml` と現在側の `cargo metadata` から 1 対 1 の移動対応を導出）、`xtask mbt-replay-policy` は `/` 境界で base 側のクレートディレクトリ接頭辞を読み替えて比較する。パス以外の意味フィールド変更、読み替え後の fixture 内容の 1 バイト以上の差分、base 側または移動先 fixture の欠落、1 対 1 でない衝突、読めない `Cargo.toml` はいずれも fail-closed で落とす。移動が 0 件のときは現行と同一の比較経路で判定する。
- **承認済み例外カテゴリのみ許可**：`frozen-fixtures.lock` 外で `"mode": "fixture"` を使う場合は、`"fixture_exception_kind"`（`"simulation"`・`"cli-replay"`・`"negative-control"` のみ）、空でない 1 行の `"fixture_exception_reason"`、リポジトリ内に実在する再生成ツールパス `"generator"`、および [MBT Fixture 例外台帳](../verification/mbt-fixture-exceptions.ja.md)（機械照合対象の英語版 `docs/verification/mbt-fixture-exceptions.md`）との 1 対 1 一致を必須とする（`INVALID_EXCEPTION`・`EXCEPTION_INVENTORY_DRIFT`）。
