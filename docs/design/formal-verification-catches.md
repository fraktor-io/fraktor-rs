# 形式検証（Quint・MBT・Lean）で未然に防いだ不具合件数（N/M）の記録・集計仕様

> **現在の仕組み（`main`、2026-12-19）。** `main` のマージキュー ruleset は有効・無効を切り替えられる。無効のときは PR が必須チェックと会話の解決を満たすと auto-merge（`gh pr merge --auto --squash`）で入り、有効のときはこの文書が書く `merge_group` の run がキューのツリーで走る。各ジョブがイベントごとにどのランナーで流れるかは、`xtask workflow-route render` がルーティング表から生成する（#1319）。重い検査は `main` で 1 時間に 1 回流れる（`ci.yml` と `lean-verify.yml` の schedule）。ただし platform のジョブ（Windows、`id-allocator`、link check の macOS の行）は 03:17 UTC の run でだけ流れる。GitHub がその schedule をまばらにしか届けない間は、`main` への 1 時間ごとの `workflow_dispatch` の run が代わりを務める（#1349）。Lean Verify は対象ごとに 1 ファイルの `tools/lean/targets/<Name>.json` を読む。
>
> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

本書は、開発中および CI における形式検証（Quint・Rust MBT・Lean 4）がマージ前に未然に防いだ欠陥件数 `N` と母数 `M` の定義、並行 PR で競合しない記録形式、検証・集計・候補抽出の手順を定める正本である。

出どころ：オーナー直接指示（2026-12-09 09:15 JST）、Issue legacy-2155。

## 1. 分子 `N`・分母 `M`・除外の定義

### 1.1 分類軸

- **検出段階（`detection_stage`）**
  - `dev`：開発中（ローカル Mac または Spark での手元検証・PR 起票前）
  - `ci-pr`：PR 上の CI（`pull_request` トリガのワークフロー）
  - `ci-merge-group`：マージキューの CI（`merge_group` トリガのワークフロー）
  - `post-merge`：マージ後発覚（`main` マージ後に発覚した欠陥＝未然防止の漏れ）
- **検出手段（`detection_method`）**
  - 形式検証（`FORMAL_METHODS`）：`quint-test`、`quint-run`、`quint-verify`、`mbt`、`lean`
  - その他：`other`（通常の単体テスト、Pekko Spec 移植、コードレビュー、実運用観測等）

### 1.2 主指標（欠陥ベース `N/M`）

- **分母 `M`**：対象期間内に `ledger/formal-verification-catches/*.json` へ記録された有効な欠陥の総件数。
- **分子 `N`**：分母 `M` のうち、**マージ前**（`detection_stage` が `dev` / `ci-pr` / `ci-merge-group` かつ `prevented_before_merge: true`）に**形式検証**（`quint-test` / `quint-run` / `quint-verify` / `mbt` / `lean`）で捕捉した件数。
- **内訳**：集計出力では、全体の `N/M` に加えて、段階別（4 段階すべて）・手段別（6 手段すべて）の内訳、マージ前 `other` 捕捉件数、マージ後発覚件数、期間外除外件数を必ず併記する。0 件の区分も `0/M` と分子・分母を明示する。

### 1.3 対象外（`N`・`M` のいずれにも混ぜないもの）

以下は欠陥件数 `N`・`M` のいずれにも含めない。

1. **意図的な負の対照テスト（ミュータント確認）**：不変条件や証明が恒真でないことを確かめるために意図的に壊した版の失敗。スキーマ上 `is_negative_control: true` はバリデータがエラーとして拒否する。
2. **ランナー障害・タイムアウト**：Apalache / Lean / CI ランナーの時間切れ（`TIMEOUT` / exit 124）、ランナー通信断、OOM・ディスク逼迫などインフラ起因の失敗。
3. **単なる構文・整形ミス**：`cargo fmt` 差分、タイプミスによる構文エラー、振る舞い・仕様・証明の欠陥を伴わない lint 指摘のみ。
4. **一次証拠のない推測**：コミット SHA・CI run/job URL・再現コマンド・テスト名等の一次証拠を確認できない過去履歴は計上しない。

## 2. 記録形式（1 件 1 ファイル・非競合構造）

並行 PR でのマージ競合を避けるため、`ledger/mbt-targets/<ID>.json`と同様に **1 件 1 ファイル**で配置する。

- 配置先：`ledger/formal-verification-catches/<id>.json`
- 単一ファイル `ledger/formal-verification-catches.json` の作成・追記は禁止する（バリデータがエラーで落とす）。
- `<id>` は `YYYY-MM-DD-<slug>` を推奨し、形式は `^[a-z0-9][a-z0-9-]{2,95}$` とする。ファイル名の拡張子を除いた部分と JSON 内の `id` は一致させる。

### 2.1 スキーマ定義

| フィールド | 型 | 必須 | 制約・意味 |
|---|---|---|---|
| `id` | string | 必須 | `^[a-z0-9][a-z0-9-]{2,95}$`。ファイル名 `<id>.json` の語幹と一致 |
| `detected_at` | string | 必須 | ISO-8601 日付（`YYYY-MM-DD`、実在日） |
| `summary` | string | 必須 | 欠陥と捕捉内容の簡潔な要約（空文字不可） |
| `detection_stage` | string | 必須 | `dev` / `ci-pr` / `ci-merge-group` / `post-merge` |
| `detection_method` | string | 必須 | `quint-test` / `quint-run` / `quint-verify` / `mbt` / `lean` / `other` |
| `target` | string | 必須 | 対象の仕様ファイル・定理・モジュール等（空文字不可） |
| `prevented_before_merge` | boolean | 必須 | `post-merge` なら `false`、それ以外（`dev` / `ci-pr` / `ci-merge-group`）なら `true` |
| `is_negative_control` | boolean | 必須 | `false` のみ許可（`true` はエラーで拒否） |
| `issue` | integer \| null | 条件付必須 | 正の整数または `null`。`issue` と `pr` の少なくとも一方は必須 |
| `pr` | integer \| null | 条件付必須 | 正の整数または `null`。`issue` と `pr` の少なくとも一方は必須 |
| `evidence` | object | 必須 | `detail`（必須文字列）に加え、`commit` / `fix_commit` / `url` / `command` / `test` / `log_excerpt` のうち少なくとも 1 つを必須とする |

未定義のトップレベルキーおよび `evidence` 内未定義キーはバリデータが拒否する。

## 3. 検証・集計・候補抽出コマンド

### 3.1 スキーマ検証（fast gates 連動）

```bash
uv run python3 scripts/formal_verification_catches.py check
```

`scripts/formal_verification_catches_test.py` は追跡中の `*_test.py` として `scripts/select_fast_gates.py` が自動で見つけ、`scripts/check_fast_gates.sh` の `python` ゲートから実行される。実データ全件に対する `check`・集計・負例検証を検査する。

### 3.2 `N/M` 集計（定期報告・PR 添付用）

```bash
# Markdown 表を出力
uv run python3 scripts/formal_verification_catches.py report --format markdown

# JSON で出力（機械処理・定期レポート連携用）
uv run python3 scripts/formal_verification_catches.py report --format json

# 期間指定（YYYY-MM-DD、両端含む）
uv run python3 scripts/formal_verification_catches.py report --since 2026-12-01 --until 2026-12-31 --format markdown
```

### 3.3 CI 失敗ログ／GitHub API からの候補抽出（補助コマンド）

```bash
# GitHub Actions の直近失敗 run から形式検証起因の候補と除外理由を抽出
uv run python3 scripts/formal_verification_catches.py extract-candidates --repo fraktor-io/fraktor-rs --limit 30 --format markdown

# 取得済みの失敗 run JSON（オフライン検証用）から抽出
uv run python3 scripts/formal_verification_catches.py extract-candidates --input /path/to/failed-runs.json --format json
```

タイムアウト（`TIMEOUT` / exit 124）やランナー障害は自動的に `excluded: true`（除外理由付き）へ分離され、実欠陥候補のみが登録候補として提示される。最終登録は一次証拠（ログ・コミット SHA）を確認した上で `ledger/formal-verification-catches/<id>.json` を追加する。

## 4. 記録導線（いつ・誰が追加するか）

1. **開発中（`dev`）**：ローカルまたは Spark で `quint test` / `quint run` / `quint verify` / Rust MBT / Lean 4 が実欠陥（負の対照ではない本物の不変条件違反・反例・証明失敗・乖離）を捕捉して修正した場合、その PR 内に `ledger/formal-verification-catches/<id>.json` を 1 ファイル追加する。
2. **PR CI / マージキュー（`ci-pr` / `ci-merge-group`）**：CI 上の形式検証が実欠陥を捕捉した場合、修正コミットを含む PR（または修正 PR）に、失敗した CI run/job URL と修正コミット SHA を一次証拠として 1 ファイル追加する。抜け漏れ確認には `extract-candidates` を定期実行する。
3. **マージ後発覚（`post-merge`）**：マージ後に発覚した不具合を修正する PR では、`detection_stage: "post-merge"`、`prevented_before_merge: false` として分母 `M` に記録し、未然防止の漏れを可視化する。
4. **定期報告**：毎時・日次・週次レポートから `uv run python3 scripts/formal_verification_catches.py report --format markdown`（または `--format json`）をそのまま呼び出し、同一定義の `N/M` を報告する。
