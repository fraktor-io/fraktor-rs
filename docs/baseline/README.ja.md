# docs/baseline — 移植の原典にする Pekko の基準

[English](README.md) | 日本語

## 現行の基準

| 項目 | 値 |
|:---|:---|
| 正のタグ | Apache Pekko **v2.0.0** |
| タグが指す commit | `9fbd2283b1cf701c90a1223bf621942c191db61f` |
| タグ object | `879512455865e4a81433c8c96fd11c2b95c5bd7d`（注釈付きタグ） |
| 決定日 | 2026-11-25 |
| 決定 | オーナー決定。新しい移植は Apache Pekko v2.0.0 を正とする |
| 機械が読む正 | `tools/pekko-source/pekko-baseline.env` |

タグと commit は、2026-11-25 に `git ls-remote --tags https://github.com/apache/pekko` で
確かめた。公式タグのうち最新の安定版は v2.0.0 である（v2.0.0 より新しいタグは
`v2.1.0-M0` だけで、マイルストーンなので除く）。

原典は `tools/pekko-source/prepare_pekko_source.sh` が作業ツリー直下の `pekko/` に用意する。
基準ファイルのタグで clone し、HEAD が基準 commit と一致しなければ失敗する。過去の基準の
`pekko/` が残った作業ツリーや、基準 commit の上に変更（追跡ファイルの変更、無視されない
未追跡ファイル、assume-unchanged / skip-worktree の印）がある `pekko/` では、消さずに失敗する
（旧原典や手を加えた原典のまま run を再開させない。利用者の変更は自動で消さない）。
git の検査自体が失敗した（壊れた index など）ときも、変更なしとは見なさず、消さずに失敗する。

原典を読むステップ（triage、port-test、verify_red、record-already-green、ledger-update）は、
同じ場所（`PEKKO_ORIGINAL_ROOT`、無ければ `pekko/`）を同じ検査（`pekko_baseline.source_tag`）に
通してから使う。verify_red は判定結果に出所（タグ、commit、原典の場所）を書き、record-already-green は
出所が欠けた・不正な・今の原典と一致しない結果を拒否して verify_red のやり直しを求める。
record-already-green が拒否したら、ワークフローは ledger-update へ進まず止まる。

## 過去の基準（履歴）

| タグ | commit | 期間 | 記録 |
|:---|:---|:---|:---|
| v1.7.1 | `9a54d1294c3ac7821bbed3c940769c3d5027d1ff` | 2026-11-11〜2026-11-25 | `pekko-v1.7.1/`（凍結スナップショット） |

- `pekko-v1.7.1/` は凍結物で、書き換えない。台帳 `ledger/nodes.yaml` の種と、TestKit 能力の
  語彙（`supplement-recount.md` §2）の出典である
- v1.7.1 の期間に green や do_not_port になったノードは、台帳の `verified_against: v1.7.1` で
  見分けられる。移植済みの Rust テストの冒頭にある出典（`Pekko v1.7.1: ...`）、`docs/goals/` の
  ゴール文書、過去の PR の検証結果も、v1.7.1 での照合の記録として残す。v2.0.0 との照合を
  済ませていないものを v2.0.0 と書き換えない
- 各ノードの v2.0.0 との照合と、その結果による `verified_against` の更新は、この切り替えとは
  別の作業で行う

## 現役の経路と履歴の区別

現役の経路は、`legacy-workflow/`、`.github/workflows/`、`tools/pekko-source/`、`ledger/tools/`、
`ledger/README.md`、`ledger/capabilities.yaml`、`.gitignore` である。ここに過去の基準の
タグと commit が残っていないことを、次のコマンドで確かめる（CI でも実行する）。

```sh
python3 ledger/tools/pekko_baseline.py check-refs
```

凍結スナップショットのディレクトリ（`docs/baseline/pekko-v1.7.1/`）を指すパスは、履歴への
参照なので許す。凍結した v1.7.1 の baseline を読むための道具（`ledger/tools/convert_baseline.py`、
`ledger/tools/recount_supplement.py`）と基準ファイル自身も対象外である。`docs/goals/`、
`docs/decisions/`、`crates/` の過去の記録は履歴として扱い、検査しない。走査するのは git が扱う
ファイル（追跡済みと、無視されない未追跡）だけで、`.fraktor-state/runs/` など git が無視する過去の run の
記録は読まない。

## 照合の状態を見る

```sh
# 現行の原典が基準タグか（基準タグを 1 行で出す。違えば終了コード 1）
python3 ledger/tools/pekko_baseline.py source-tag

# 原典でパスが変わったノード・削除されたノードの根拠表と台帳の整合、旧 id の参照 0 件
uv run --with pyyaml python3 ledger/tools/relocate_nodes.py check

# 台帳の照合済みタグの検査と集計。現行タグで未照合のノードの一覧と、
# 現行の原典にファイルが無いノードの件数も出す
uv run --with pyyaml python3 ledger/tools/pekko_baseline.py check-ledger \
  --ledger ledger/nodes.yaml --pekko pekko --list-unverified
```

未照合のノードをどう減らすかは、2 つの記録が持つ。

- `v2.0.0-reverification.md`：判定済み 175 ノードの v2.0.0 再照合（1 ノード 1 行の根拠。台帳の
  `verified_against` を v2.0.0 に揃えた）
- `v2.0.0-missing-unported.md`：v2.0.0 の原典にファイルが無い 23 ノード（移動 9・原典で削除 14）。
  2026-11-25 の決定で、原典で削除の 14 件は `do_not_port`、移動 8 件は `id` を v2.0.0 のパスへ
  付け替え、移動（ケースのみ）の 1 件は後継のケースを移植するときに記録する。旧 id と新 id の
  対応、削除コミット、確認日は根拠表 `v2.0.0-port-targets.tsv` にある

v2.0.0 で原典に新しく入ったテストで、台帳にノードが無いものは `v2.0.0-new-docs-tests.md` が
記録を持つ（`docs/src/test` の 10 ファイル。`docs` モジュールなので、すべて `do_not_port`）。

- 台帳で `verified_against: v2.0.0` なのに、上の 3 報告書の表に載っていない id（未記載）は、
  `uv run --with pyyaml python3 ledger/tools/report_ledger_1to1.py list-undocumented` が標準出力に出す。
  一覧のファイルは作らない（#1416。台帳から全部導けるので、置くとノードを照合する PR が毎回同じ一覧に
  行を足して競合する）。前に置いていた `v2.0.0-undocumented-nodes.tsv` は #1747 で消した。
  今の未記載は `list-undocumented` で見る。件数は `check` の 1 行目にも出る。報告書の行と台帳が 1 対 1 かは `report_ledger_1to1.py check` が
  CI で見る

## 多言語化の対象外（機械連携ファイル）

次の 4 ファイルは `ledger/tools/` の自動生成または機械解析と直接結びついているため、ドキュメントのみの英日対訳化（#201）では日本語のまま変更せず残している。これらを英語化するには、`ledger/tools/` 側の更新を伴う別 PR が必要である。

- `v2.0.0-spec-port-gaps.md`：`ledger/tools/spec_port_gaps.py` が週次で自動生成し、`ledger/tools/spec_port_gaps_guard.py` が更新を制限している。
- `v2.0.0-reverification.md`、`v2.0.0-missing-unported.md`、`v2.0.0-new-docs-tests.md`：`ledger/tools/report_ledger_1to1.py` が日本語の見出し正規表現と表の列見出し（`パス（v2.0.0）`）を直接解析している。

## 基準を変えるとき

1. `tools/pekko-source/pekko-baseline.env` の現行タグ・commit・タグ object・決定日を書き換え、
   それまでの現行タグを `PEKKO_HISTORICAL_BASELINES` に足す（`<タグ>:<commit>` をカンマで
   区切る。空白で区切ると、シェルが 2 項目目をコマンドとして実行する）
2. この README の表に決定を記録する
3. `pekko_baseline.py check-refs` と `check-ledger` が通ることを確かめる
4. 旧い基準の報告書・未記載の一覧と、それを検査する `ledger/tools/report_ledger_1to1.py`（回帰テストも）は、
   その基準の記録として凍結し、過去のタグを書いてよい道具（`pekko_baseline.py` の `HISTORY_TOOLS`）に移す

## 既知の制限

null タグの9行は、見出しの件数と行を同時に変えると、逆向きの変更を検出できない。

- 規則の書き方が重なっている：RULES[1] の文言は「全 id が台帳にあり、照合タグが一致」だが、台帳に無い id を報告するのは検査4だけで、検査1は照合タグだけを見る。
- 使われていない category がある：CATEGORIES の `other` を Classifier が返す経路はなく、テストで使っているだけである。
- 照合タグの列が無い2報告書（missing-unported と new-docs-tests）は台帳の id の存在だけを見て、対象ノードが報告書から漏れる逆向きの変更を検出できない。
- YAML 構文エラーや台帳ファイルの欠落はトレースバックで落ちる：終了コードは1で CI は止まるが、メッセージは整っていない。
- どの行も `|` で始まらない表は黙って読み飛ばされる。宣言件数と未記載の一覧を読み飛ばしに合わせて両方書き換えると、検査3と検査5の両方が通る。どちらか一方だけの書き換えは、検査3か検査5で検出される。
- 節の見出しにある件数（「表（173 行）」など）は照合していない：見るのは報告書冒頭の件数だけである。
