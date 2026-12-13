# Issue #1847: 非 Rust 変更時の `scripts/check_pr.sh` における `check:aislop` 実行設計

## 背景

`scripts/check_pr.sh` は #1502 のスコープ絞り込み以降、`scope` が空（非 Rust 変更）または `syn-check` のとき `scripts/check_fast_gates.sh --skip-aislop` を渡していた。このため、Python や JavaScript など Rust 以外のファイルだけを変更した PR（例：#1710）が手元（Spark）の `check_pr.sh` を exit 0 で通過し、PR の CI の `npm run check:aislop` で `code-quality complexity/file-too-large` により初めて落ちる事象が発生した。

## なぜ `check:aislop` から `cargo clippy` を分離できないか

現行の構成（`aislop@0.22.2` + `j5ik2o/ci` `aislop-check-v8` + `scripts/aislop-accepted.json`）では、Rust 以外の検査（`code-quality`・`oxlint`・`biome`・`knip`・`ai-slop`・`security`）だけを残して `cargo clippy` を止める経路を作れない。理由は以下の 4 点である。

1. **起動役の固定（`scripts/aislop-check-bootstrap.mjs`）**: `package.json` の `check:aislop` が呼ぶ `scripts/aislop-check-bootstrap.mjs` は `j5ik2o/ci` 正本の無改変写し（`scripts/aislop-check-pin.json` で SHA-256 固定、CI の `aislop-bootstrap-verify` で検証）であり、本リポジトリ側で引数を足せない。
2. **正本 `check-aislop.mjs` の固定呼び出しと空振り検査**: 正本はリポジトリルートで `aislop scan --json` を固定引数で起動し、`scripts/aislop-accepted.json` に列挙された全エンジン（`format`・`lint`・`code-quality`・`ai-slop`・`security`）の稼働と `missingToolsAllowed` 外のツール欠落を厳密に検査する。
3. **`aislop@0.22.2` の言語検出と `runClippy`**: `node_modules/aislop/dist/cli.js`（`lintEngine.run` / `runGenericLinter`）はリポジトリルートの `Cargo.toml` から `rust` を検出し、`cargo` が見つかると `cargo clippy --message-format=json --quiet` を無条件に起動する。仮に `--exclude` を渡せても、`runClippy` 実行後に `context.files` でフィルタする構造のため `cargo clippy` 自体の起動は防げない。
4. **`PATH` から `cargo` を隠す回避策の不成立**: `cargo` を隠すと `aislop` が `missingTools` に `cargo` を記録し、`check-aislop.mjs` が `missingToolsAllowed` に無いツール欠落として失敗させる。`scripts/aislop-accepted.json` への `cargo` 追加は #1847 の「やらないこと（aislop の規則や受け入れ一覧を変更しない）」に反し、CI での `cargo` 欠落検知も弱める。

## 採用した設計と代替案

| 案 | 内容 | 採否と理由 |
|---|---|---|
| **案 1（採用）: `select_fast_gates.py` による入力ベース選択＋Spark の `target/` 再利用** | `scripts/check_pr.sh` から `--skip-aislop` の強制を外し、`scripts/select_fast_gates.py` が変更パスから `aislop` ゲートを選んだときだけ `npm run check:aislop` を実行する（`scope` が空でも `syn-check` でも同様）。 | **採用**。`docs/*.md` や `ledger/*.yaml` のみの変更では `aislop` 自体が選ばれず `cargo clippy` も走らない。Python・JS・`tools/syn-check/*.rs` など `aislop` が読むファイルを変えたときのみ実行され、PR の CI と同じ指摘を手元で再現できる。Spark（`heavy-queue-remote-check`）では `target/` キャッシュを再利用するため、Rust 未変更時の `cargo clippy` は増分確認のみで終わる。 |
| **案 2（将来の分離案）: 上流 `aislop` と `j5ik2o/ci` `check-aislop.mjs` の拡張** | 上流 `aislop` に言語単位の lint 除外（例：`--exclude-language rust` で `runClippy` 起動前にスキップ）を追加し、`j5ik2o/ci` の `check-aislop.mjs` に非 Rust 変更向けオプション（`missingToolsAllowed` は緩めず Rust lint だけを明示除外し、残りのエンジンと対象ファイル数の空振り検査を維持）を追加したうえで `scripts/aislop-check-pin.json` を更新する。 | **将来の代替案として記録**。上流パッケージと共通 CI 正本の改修を要するため #1847 のスコープ外だが、ローカル Mac 実行の負荷削減が必要になった場合の正統な分離経路となる。 |
| **案 3（不採用）: `check_pr.sh` 独自の非 Rust 専用チェッカー並走** | `aislop` を呼ばずに `oxlint`・`biome`・`knip` と独自の Python 行数検査を `check_pr.sh` に組む。 | **不採用**。`aislop` の `code-quality`・`ai-slop`・`security` 規則と二重管理になり、PR の CI との乖離を再発させる。 |

## `syn-check` スコープの扱い

`tools/syn-check/*` だけの変更（`scope=syn-check`）でも、`tools/syn-check/src/*.rs` は `GATE_INPUTS["aislop"]` の `*.rs` に一致し、PR の CI の `check:aislop` の走査対象に含まれる。Rust 段としては `syn-check` の試験と各 crate への checker だけを実行し、fast gates では `select_fast_gates.py` の判定どおり `aislop` を実行することで、PR の CI との取りこぼしを防ぐ。

## 不変条件

- PR の CI（`.github/workflows/ci.yml`）と `merge_group` の検査範囲は変更しない。
- `scripts/aislop-accepted.json` および `scripts/aislop-check-bootstrap.mjs` / `scripts/aislop-check-pin.json` は変更しない。
