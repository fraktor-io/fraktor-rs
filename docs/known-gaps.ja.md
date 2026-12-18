# 見つけた穴の台帳

[English](known-gaps.md) | 日本語

issue を開かずに1行で足す穴の台帳である（重さが中と軽のもの）。このファイルの決まりは2つである。

- Pekko とのずれは入れない（それは [docs/pekko-differences/](pekko-differences/README.ja.md)）。
- 直すのは、その箇所を次に触る PR の中で。

## 一覧

| 重さ | 穴 | 見つけた所 | 直す候補 |
|:---|:---|:---|:---|
| 軽 | `test:aislop` は CI で流していない。正本のテストは `j5ik2o/ci` で流す。`check:aislop` は必須の `check` ジョブ（`.github/workflows/ci.yml`）の中にある | takt-dash運用担当の洗い出し（pin を持つ20リポジトリ、オーナーの頼み） | CI に足さない（オーナーの決め。オーナーの「広げるな」による） |
