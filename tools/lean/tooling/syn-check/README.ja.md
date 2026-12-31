# syn-check の判定を Lean で証明する試作（#1591）

[English](README.md) | 日本語

lock-callback の (a)「ガードが生きている間の代入で、行き先が `dyn` か閉包を持つ欄なら違反」だけを、規則のデータと小さな判定エンジンに分け、エンジンが危ない形を見逃さず、直した形を落とさないことを Lean 4 で証明した。CI の必須には入れていない。

## 分け方

| 場所 | 中身 |
|---|---|
| `tools/syn-check/judge/src/replaced_drop.rs` | 規則のデータ `LOCK_CALLBACK`（`Rule` の値）と、それを読む判定エンジン `judge`。小さな構文（`Assign`・`Place`・`Step`・`TyNode`・`Binding`・`Context`）もここ。依存なし。`while` と添字と `match` だけで書く |
| `tools/syn-check/src/rules/lock_callback/lowering.rs` | syn の AST から小さな構文への変換。エンジンの外で、証明しない（既存の試験とフィクスチャで確かめる） |
| `SynCheck/Judge.lean` | Aeneas の出力（手を入れていない）。`extract.sh` で作り直す |
| `SynCheck/Model.lean` | エンジンの各関数が計算するものを、リストの関数で書いたもの |
| `SynCheck/Refine.lean` | 訳したエンジンが、どの規則のデータでも `Model` のとおりに計算すること（`judge_spec`）。ループは `-loops-to-rec` で再帰関数に訳し、残りの長さで再帰して証明する。Aeneas の tips-and-tricks に従い、`omega`・`simp_all`・`Aeneas.Std` の定義の unfold を使わない（`Vec.deref` だけは補題が無いので `deref_val` の中で開く） |
| `SynCheck/Spec.lean` | 規則の意味。危ない形 `Dangerous` と直した形 `Fixed`。規則のデータにもエンジンのループにも触れずに書く |
| `SynCheck/Properties.lean` | `LOCK_CALLBACK` で、報告は危ない形だけ・危ない形はすべて報告・直した形は報告しない |
| `Axioms.lean` | 定理の使う公理を出す |
| `mutants.py` | エンジンか規則のデータを1か所ずつ壊し、証明が通らないことを確かめる |

## 定理

`Spec.lean` の言葉で述べる。`Dangerous cx a f` は、代入 `a` がガードの生きている間（`live`）にあり、欄 `f` の宣言のどれかが `dyn`・閉包の trait で縛った型引数（関数と `impl` の型引数か、欄を宣言した構造体の型引数、#1606）・閉包の境界を持ち、`f` が代入の行き先に至る欄の名前か、行き先が書き込むガードの束縛（同じ名前の最も内側の `let` で、ガード・ガードを借りた値・`with` の区間の引数のどれか）が通った欄であること。束縛からの段は `-`・`!` 以外ならどれでもよい（メソッド呼び出しと `?` も、#1607）。

- `engine_reports_only_dangerous`：エンジンが欄 `f` を返すなら `Dangerous cx a f`（誤検知がない）。
- `engine_misses_nothing`：`Dangerous cx a f` なら、エンジンはどれかの欄を返す（見逃しがない）。
- `engine_passes_fixed`：直した形ならエンジンは何も返さない。直した形は、ガードの外へ出した代入（`live = false`）、ガードの束縛そのものの付け替え（`slot = other.lock()`）、行き先の欄がどれも外のコードを持たない、行き先の根がガードを持たない束縛、の4つ。notes が勧める `replace`・`take`・`get_or_insert` はメソッド呼び出しで代入ではないので、エンジンに届かない。これは変換の側の話で、フィクスチャ `dropped_under_guard.rs`（51・105・111 行）が見ている。
- 3つとも `⦃ ⦄` の形で、エンジンが必ず値を返す（範囲外の添字・あふれ・止まらないループが無い）ことも含む。

使う公理は `propext`・`Classical.choice`・`Quot.sound` だけ。`sorry` と `native_decide` は無い。

## 壊したエンジン

`python3 mutants.py` が、下の 14 通りをそれぞれ訳し直して `lake build` する。14 通りとも証明が通らない。何も変えない対照は通る。

| 名前 | 壊し方 | 落ちる所 |
|---|---|---|
| `live-inverted` | ガードの生死の条件を逆にする | `Refine` |
| `data-not-only-live` | データ：ガードの外の代入も報告する | `Properties` |
| `data-no-trait-objects` | データ：`dyn` を外のコードとみなさない | `Properties` |
| `data-no-fnonce` | データ：`FnOnce` を閉包の trait から外す | `Properties` |
| `data-no-guard-fields` | データ：束ねたガードが通った欄を見ない | `Properties` |
| `data-value-as-guard` | データ：`with` の引数の代わりにただの値をガードとみなす | `Properties` |
| `rebind-reported` | 束縛そのものへの代入を、書き込みとみなす | `Refine` |
| `no-method-call` | メソッド呼び出しを経た場所を束縛への書き込みとみなさない（#1607 の前） | `Refine` |
| `negation-as-place` | `-`・`!` を経た式も束縛への書き込みとみなす | `Refine` |
| `first-field-only` | 行き先の最初の欄だけを見る | `Refine` |
| `data-no-owner` | データ：`self` の欄を持ち主の構造体で引かない | `Properties` |
| `owner-ignored` | 持ち主の比べを捨てる | `Refine` |
| `generic-name-ignored` | 型引数の名前を比べない | `Refine` |
| `own-generics-ignored` | 欄を宣言した構造体の型引数を見ない（#1606 の前） | `Refine` |

コードを壊すと `Refine`（エンジンが `Model` を計算する）で、データを壊すと `Properties`（データが意味に合う）で落ちる。

## 流し方

証明は `tools/lean` の lake の project の `SynCheck` ライブラリ（`tools/lean/targets/SynCheck.json` の `"src_dir": "tooling/syn-check"`）で、ほかの証明と Aeneas の release・Mathlib を共有する。CI は `.github/workflows/lean-verify.yml` で、judge を訳し直して `SynCheck/Judge.lean` と比べ、訳し直した物に対して証明を通す。手元では、Aeneas の release とビルド済みの Mathlib へ `tools/lean` から symlink を張れば、Mathlib をビルドし直さずに済む（Aeneas は CI と同じ `nightly-2026.12.04-bdd300b` を使う）。

```sh
cd tools/lean
ln -sfn <Aeneas の release を展開した場所> .aeneas
mkdir -p .lake && ln -sfn <ビルド済みの Mathlib を持つ packages> .lake/packages
```

`.aeneas` がすでに symlink のときに `-n` なしで張り直すと、リンク先のディレクトリの中に symlink が作られ、展開した Aeneas の実行ファイルを上書きしてしまう（`.lake/packages` も同じ）。共有の置き場では読み取りだけにし、書き込めない置き場を使う。

Lean の実行は `tools/lean/scripts/build.sh` から流す（#1697、#632）。このスクリプトは Mac 全体で1つのロック（`$HOME/.cache/lean/lean.lock`）を取ってから実行し、ほかの Lean の実行がロックを持っていれば終わるまで待つ。Mac 全体で同時に流す Lean は1本で、`LEAN_NUM_THREADS` の既定値は 4。手元で流すのは Charon と Aeneas による抽出の再生成までで、証明の検査（`lake build` と公理の確認）は Draft の PR の CI で流す。`mutants.py` は負の対照を確かめたいときだけ流す。

`build.sh` 経由で `lake serve` を起動すると、言語サーバーが終了するまでロックを持ち続け、ほかの Lean の実行は待つ。エディタ利用に支障が出た場合は、必要な例外をその時点で検討する。[#1724 の裁定](https://github.com/fraktor-io/fraktor-rs/issues/1724#issuecomment-7608115795)

依存パッケージだけをビルドするときも、リポジトリのルートから `tools/lean/scripts/build.sh lake build +Aeneas` のように正規の入口を使う。入口を通せば、依存側のビルドもロックの中で動く。

手元で流すのは次の再生成だけにする。

```sh
scripts/build.sh run bash tooling/syn-check/extract.sh                        # judge を Lean に訳す（tooling/syn-check/.extract/Judge.lean）
cp tooling/syn-check/.extract/Judge.lean tooling/syn-check/SynCheck/Judge.lean        # 訳し直したときだけ
```

証明と公理の確認は、PR が Ready になってから PR の CI（`lean-verify.yml`）が流す。次のブロックはその参考で、手元では流さない。

```sh
scripts/build.sh lake build SynCheck                                  # 証明を確かめる
scripts/build.sh lake lean tooling/syn-check/Axioms.lean                      # 使う公理
```

`mutants.py` は壊したエンジンが落ちることを確かめたいときだけ流す（`scripts/build.sh run python3 tooling/syn-check/mutants.py`）。`extract.sh` と `mutants.py` は直接流しても、自分で `build.sh` を通ってロックを取る。

## 結果を変えないこと

エンジンへ置き換えた後の syn-check と main（b5cb43c87）の syn-check で、`--rules lock-callback` を `crates/` の全 crate と `tests/ui/synthetic/lock-callback` に流し、出力を比べた。lock-callback の違反は置き換えの前も後も 46 件（フィクスチャ 44 件、crates 2 件）で、所要時間の行を除くと差は無い。そのうち (a) の違反は 9 件（フィクスチャ 7 件、`coordinated_shutdown_value.rs:291` と `termination_watcher.rs:80`）。`cargo test`（tools/syn-check）は全件通る。

#1606・#1607 の直しでは結果が変わる。直した syn-check で `crates/` に流すと、main（dddd5a6b3）で 0 件だった lock-callback の違反が 2 件出た（`coordinated_shutdown_future.rs` の `outcome` と `ask_protocol.rs` の `on_settle`。どちらも欄の型が型の別名 `RunOutcome`・`AskSettle` の先の `dyn` だった）。同じ PR で、`outcome` は `get_or_insert`、`on_settle` は `replace` で取り出してガードの外で落とす形に直し、0 件に戻した。フィクスチャは 46 件から 65 件（`type_holes.rs` 10 件、`written_through_method.rs` 4 件、`clone_holes.rs` 5 件。#1848 の `Clone` の判定と #1849 の借りた束縛は変換と走査の側で、エンジンと証明は変えていない）。

## 証明の途中で見つかった規則の穴

「見逃しがない」は `Spec.lean` の `Dangerous` に対してである。`Dangerous` は、今のコードが見る範囲を4か所でそのまま採っている。関数と `impl` の型引数で境界を引く、名前のある欄だけを見る、ガードへの書き込みとみなす段は `PlaceStep` の5つ、欄は名前だけで引く。下の穴は、この4か所を `Spec.lean` に書くときに見つけた（証明が落ちて見つけたのではない）。見本は `holes/lib.rs.txt` で、main（b5cb43c87）の syn-check と置き換えた後の syn-check のどちらでも、報告は 12 行と 82 行の2件だけだった。

| 穴 | 見本の行 | 今の判定 |
|---|---|---|
| 構造体の型引数の境界を見ず、関数と `impl` の型引数の名前で探す。`struct Renamed<F: Fn()>` を `impl<G: Fn()>` で書くと、欄の型 `F` は閉包と分からない | 24 | #1606 で直した。`FieldDecl` に構造体の型引数を持たせ、`Spec.lean` の `ForeignNode` も広げた（証明の範囲） |
| 名前の無い欄（`self.0`）は名前を持たないので、欄の型を引けない | 33 | #1606 で直した。変換が `self.0` を持ち主つきの欄 `0` に下ろす（変換の側。証明の外） |
| 型の別名（`type SharedSink = Arc<dyn EventSink>`）の先を見ない | 46 | #1606 で直した。変換が同じファイルの別名の先の型を集める（変換の側。証明の外） |
| 閉包の trait を親に持つ trait（`trait Callback: Fn()`）で縛った型引数を閉包と見ない | 59 | #1606 で直した。変換が同じファイルの trait の親をたどる（変換の側。証明の外） |
| 束ねたガードへメソッド呼び出しを経て書く（`*slot.as_mut().unwrap() = s`）と、ガードが通った欄を見ない | 71 | #1607 で直した。`PlaceStep` を `-`・`!` 以外のすべての段にし、エンジンと証明を直した（証明の範囲） |
| 欄を名前だけで引くので、別の構造体の同じ名前の欄（`sink: Mutex<u32>`）でも報告する | 82 | 誤検知。#1608 で直した（`self` の欄は `impl` の対象の構造体で引く） |

1〜4 行目と 6 行目は、小さな構文が持つ情報（構造体の型引数、名前の無い欄、別名の先、trait の親、欄の持ち主）の不足による。構造体の型引数は宣言の性質なので小さな構文に足し、名前の無い欄・別名・親の trait は、同じファイルの宣言を変換の側で解く（別名と親の trait をエンジンで解くと、たどる再帰の停止を証明することになる）。直した後の syn-check では、見本の 12・24・33・46・59・71 行を報告し、82 行を報告しない。5 行目はエンジンの `written_binding` と `Spec.lean` の `PlaceStep` の選び方そのもので、規則の意味（`PlaceStep`）とモデル（`placeStep`）とエンジンを同じ PR で広げた。

ガードが生きているか（`live`）は、エンジンの外の `scan.rs` が決めて渡す。そこは証明していない。
