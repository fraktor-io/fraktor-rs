<!-- SPDX-License-Identifier: Apache-2.0 -->
# tools/xtask

[English](README.md) | 日本語

`#767`（Stage 1a、読み取り専用・CI 非切替）向けの独立した CI ツールワークスペースです。
`.github/workflows/` への変更および本番 CI ルーティングの切替は含みません。

## クレート境界

- `xtask-domain`: 外部依存ゼロの `#![no_std]` ライブラリ。Shared セレクタコア（`selection` / `graph` / `derive` / `evidence` の識別子束縛）を保持します。
- `xtask`: 読み取り専用 CLI（`inventory` / `shadow` / `trees` / `compare`）とソース・マニフェスト走査（`syntax` / `augment`）。`xtask-domain` にのみ依存し、逆方向の依存は持ちません。
- `pr-agent-eval-domain`: 外部依存ゼロの `#![no_std]` ライブラリ。PR-Agent 評価ハーネス（#1118）の採点と判定の規則を保持します。アームの実行と採点は `xtask` の `pr-agent-eval` バイナリが行います。[pr-agent-eval/README.ja.md](pr-agent-eval/README.ja.md) を参照してください。

### 必須アーキテクチャ不変条件

Shared セレクタコア（`xtask-domain` の `selection` / `graph` / `derive` / `evidence`）は、Tool 専用ターゲット（`release` / `merge_line`）および `xtask` に依存してはなりません。
Shared セレクタの変更は `"both"`（Product + Tools CI）へルーティングされ、独立した Tool 専用ターゲットのみ `"tools"` へルーティングされます。
この境界は `tools/xtask/xtask-domain/Cargo.toml`（依存ゼロ）と `tools/xtask/xtask-domain/tests/selection_graph_test.rs` のテストで機械的に検証されます。

## Stage 1a 読み取り専用コマンド

- `xtask inventory <rev>`: 指定リビジョンの通常ファイルと read / generate / register 辺を走査し JSON インベントリを出力します。
- `xtask shadow <pull_request|merge_group>`: 標準入力から `git diff --raw --no-abbrev -z --no-renames` を読み取り、選択ルートと必須ジョブを出力します。
- `xtask trees <pull_request|merge_group> <base> <head>`: base / head インベントリと Git 履歴を照合し、欠落辺を補完した上で選択結果を計算します。
- `xtask compare <pull_request|merge_group> <base> <head>`: `trees` の計算結果と候補プロポーザルの一致を検証します。
