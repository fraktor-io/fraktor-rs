# 設計：本文の編集で Fraktor CI Gate が隠れないようにする（Issue #785）

[Issue #785](https://github.com/fraktor-io/fraktor-rs/issues/785) の設計メモ。

`main-pr-base-change.yml` は #1411 で外した。下の「付け替えの運用」と「残る窓」は #1411 より前の形で、今の形は末尾の「#1411 で外したこと」にある。

## 何が起きていたか

`Main PR CI` は `pull_request` の `edited` を受けていた（#694）。
本文やタイトルだけの編集では、両方のジョブを飛ばしていた。
飛ばした gate は、`Fraktor CI Gate` とは別の名前で出していた。

それでも、編集のたびに `Main PR CI` の check suite が head の上に新しくできる。
GitHub は、必須のチェックを、その workflow の最新の suite から読む。
その suite には `Fraktor CI Gate` が無い。
そのため、前の suite の成功が数えられなくなり、緑の PR がキューに入れなかった。
Cursor Bugbot が本文に要約を書き足すときも、同じことが起きる。

## 変えたこと

| ファイル | 変更 |
|:---|:---|
| `.github/workflows/main-pr-ci.yml` | `edited` を受けない。gate の名前は、いつも `Fraktor CI Gate` |
| `.github/workflows/main-pr-base-change.yml` | 新設。`edited` を受ける。base が変わったときだけ、head に commit status `Fraktor CI Gate` を failure で付ける |

- 本文やタイトルだけの編集では、`Main PR CI` の suite ができない。
  `Main PR base change` の suite はできるが、ジョブは飛ばされ、必須の名前は出さない。
  別の workflow の suite は、`Main PR CI` の gate を隠さない。
- base を付け替えたあとは、新しい HEAD を push するまで BLOCKED になる。
  status は SHA に付くので、PR を close して reopen しても消えない。
  push すると、新しい base で GitHub が作った試験マージの上で `Main PR CI` が流れ、#764 の守りも働く。
  新しい HEAD には status が無いので、`Main PR CI` の結果だけで決まる。
- `merge_group` の経路と、必須の3件の名前は変えていない。

## 付け替えで CI を流さない理由

GitHub は、base を付け替えても `refs/pull/N/merge` を作り直さない。

- #800 は、main の祖先にあたる古い base（455c086）から main へ付け替えた。
  15 分以上たっても、試験マージの第1親は 455c086 のままだった。
  #764 の守りは「第1親が main の歴史の中にある」ことしか見ないので通り、古い base の試験マージで成功した（run 47162627039）。
  今までの `edited` の経路でも、この偽の成功は起きていた。この変更で塞がる。
- #808 は、main から分かれた base から付け替えた。5 分以上たっても作り直されず、#764 の守りで落ちた（run 47165392256）。

付け替え先の試験マージは、push されるまで GitHub の側に無い。
そのため、付け替えたら必須の gate を落として push を促す。

## status の判定（実測）

job の token で付けた commit status は、同じ名前の check run といっしょに必須の判定に使われる。

| check run | status | 結果 | status を付けた run |
|:---|:---|:---|:---|
| success | failure | BLOCKED | 47159634663（#788） |
| failure | success | BLOCKED | 47159642191（#789） |
| success | success | CLEAN | 47159980978（#788） |
| success | pending | BLOCKED | 47160142746（#788） |

`workflow_dispatch` で流した `Main PR CI` の suite は、必須の判定に使われない。
同じ head で failure にしても #788 は CLEAN のままで（run 47157488120）、success にしても #789 は BLOCKED のままだった（run 47157496794）。
このため、付け替えのときに `Main PR CI` を dispatch で流し直す案は採らなかった。

## 照合（検証用の PR、本番のキューには入れていない）

| 場合 | PR | 結果 |
|:---|:---|:---|
| 今の版で、緑のあとに本文を編集 | #791 | skipped の suite 127547760339 ができ、必須の3件が成功のまま BLOCKED。enqueue は `Required status check "Fraktor CI Gate" is expected.` で拒否（#777 と同じ） |
| この版で、Bugbot と手で本文を編集 | #794 | text edit の run（47160626808、47160656070、47161765649）のあとも CLEAN。`Main PR CI` の suite は増えない |
| この版で、CI が失敗したあとに本文を編集 | #795 | BLOCKED（`Fraktor CI Gate` が failure） |
| この版で、古い base の成功を持ったまま付け替え | #810 | 7 秒後に failure の status（run 47167831929）。enqueue は `Pull request has failing required statuses and Pull request Required status check "Fraktor CI Gate" is failing.` で拒否 |
| この版で、付け替えのあとに新しい HEAD を push | #810 | `Main PR CI`（run 47167113204）が、第1親が main の先端 b209694 の試験マージ 7641eaa で成功し、投入できる状態（UNSTABLE）に戻った |

本文の編集のあとの実際の enqueue の応答は、#785 の PR そのもので取る（PR 本文に記録する）。

## 付け替えの運用

付け替えるときは、先に auto-merge を外し、キューに入っていれば取り出す。
付け替えたあとは、新しい HEAD を push し、その HEAD で正規の CI が通ってから投入する。
main を取り込むコミットを push すれば、新しい HEAD になる。

## 残る窓

付け替えから status が付くまで、runner が拾う時間だけかかる（#810 で 7 秒、#796 で 50 秒、#797 で 62 秒）。
その間は、古い base の成功で CLEAN に見える。
この窓でキューに入っても、`merge_group` が新しい base の上の実際のマージで必須の3件を検査し直すので、main は守られる。

窓を閉じる手として、`Main PR CI` に `edited` を戻す案も測った（#815）。
`edited` を受けると suite がイベントと同時にでき、付け替えの 4 秒後に BLOCKED になった（run 47169479505）。
本文だけの編集では、同じ HEAD の正規の run の結果を引き継ぐ。
ただし、そのたびに約 63 秒 BLOCKED が挟まった（run 47169212731）。
付け替えのあとに本文を編集すると、古い base の成功を引き継いでしまう穴もある。
このため採らなかった。

## 残ること

- この変更より前に skipped の suite ができた PR は、新しい HEAD を push するまで BLOCKED のまま。
- fork の PR では token が読み取り専用なので、status を付けられず、付け替えのあとも古い成功が残る。そのときも `merge_group` が検査し直す。
- `Quint Verify` は前から `edited` を受けておらず、付け替えでは流れない。付け替えのあとの push で流れる。

## #1411 で外したこと

[Issue #1411](https://github.com/fraktor-io/fraktor-rs/issues/1411) で `main-pr-base-change.yml` を消し、`pull_request` の `edited` を受ける workflow を無くした。

- 題や本文の編集のたびに、ジョブが skipped の run が1本できていた。2026-12-05 19:45〜2026-12-06 00:37 UTC（4.88 時間）の repo の run 1000 本のうち 96 本（1時間あたり 19.7 本）がこれで、96 本とも skipped だった。
- 付け替えの実例は、#785 の検証用の PR（#796〜#811）のほかに無かった。
- 付け替えのあとに古い base の `Fraktor CI Gate` の成功が残っても、キューの `merge_group` の run が今の main の上で必須の3件を作り直す。`ci.yml` の `Verify merge group parents` は、group の base が group の head の第1親の連なりにあることを確かめる。
  - #1377 は、PR の `Main PR CI` が base 900e76e で通り（run 47576200656）、`merge_group` の run は 9 コミット進んだ main の 2d8650b の上で流れて通った（run 47581493522）。
  - #1372 は、PR の `Main PR CI` が base 900e76e で通ったが、`merge_group` の run（base 137aeee、run 47580041152）で `cargo test` が落ちてキューから外れた。PR の側の緑は、キューの判定を代えない。
- `Main PR CI` は base が main の PR でしか流れない（`branches: [main]`）。別の base から main へ付け替えた PR には `Fraktor CI Gate` が無く、push するまで expected のまま入れない。古い成功が残るのは、main から別の base を経て main へ戻した PR だけで、そのときも上の `merge_group` が今の main で検査し直す。
- 付け替えのときに auto-merge を外す運用は要らない。

`scripts/workflow_triggers_test.py` の `PrEditTriggers` は、どの workflow も `edited` を受けないことを、#1411 より前の定義を負の対照にして確かめる。`BaseChangeIsCheckedInTheMergeGroup` は、必須の3件がどれも `merge_group` で作られることと、`Verify merge group parents` が `merge_group` で流れることを、それぞれを外した版を負の対照にして確かめる。
