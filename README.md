# fastsh-linux

> 「出力の蒸留（目次圧縮）でトークン消費を削る」という発想が良さげだから、Linux にも移植してみた。
>
> きっかけは @studio_yebisu の fastsh 紹介ポスト（2026-12-07）:
> https://x.com/studio_yebisu/status/2129936034653950111

これは、Windows 向け OSS [fastsh](https://github.com/QwinkleTee/fastsh)（QwinkleTee 作、MIT License）の機能のうち、Linux でも効くものを移植した **Linux port** です。本家が Windows の痛み（プロセス起動コスト、Defender のスキャン、パイプ放置によるハング）への対策として作られたのに対し、こちらは Linux / AI エージェント作業向けに、主に次の3点を担います。

- **出力の蒸留（smart_digest）**: 長いコマンド出力をそのまま AI に渡さず、行番号つき構造マップ（`L...` 表記）に縮めて返し、全量は spill ファイルに保存する。必要な箇所は後から `--lines A-B` / `--find` / `--section` で取り寄せる
- **往復の削減**: 複数コマンドを `run_batch` で並列に1回で実行する
- **ハングの排除**: 本体が終わったのに孫プロセスがパイプを握り続ける場合、150ms の猶予後にプロセスグループごと始末して即座に返る

## 状態

- 版: **0.2.2**（Phase 0.2。本家の版番とは独立した採番です）
- 0.2.2 の変更点: MCP クライアントに応じた出力上限（MTU）のネゴシエーション、`run_batch` の `max_concurrency` / `fail_fast`、`session` の応答サイズ上限に対応
- 0.2.1 の変更点: `run_batch` は `jobs` の `after` / `after_any` による DAG 実行と `$OUT_<id>` / `$FILE_<id>` による依存ジョブの標準出力の受け渡しに対応。 `session` は正規表現または TCP ポートでの `wait_for` と `list` に対応
- 0.1.3 の変更点（本家 v1.4.0 への追随）: 移植元を本家 v1.1.0 から **v1.4.0** の差分のうち Linux で意味のある部分に追随させた。信号行の分類を部分文字列一致から本家の `classify_signal_line`（Error／Warning／None の3値、単語境界マッチ、「0 failed」「Errors: 0」「exit code 0」をエラー扱いしないゼロ件抑制、CJK キーワード対応）に置き換え、`smart_digest` がリード範囲外のエラー行を行番号付きで優先表示し、警告は残り予算の範囲でのみ表示するようにした（本家「エラーを行を警告より優先」方針の適応）
- 0.1.2 の変更点（2026-12-08 のソース監査で見つかった欠陥の修正）: spill ファイルを 0600 / 保存先ディレクトリを 0700 で作成し、保存のたびに24時間より古い spill を削除するようにした。キャッシュ／spill ディレクトリが symlink の場合は使用を拒否する。コマンド出力とセッション出力のキャプチャに合計 32MiB の上限を設け、超過分は捨てて結果に truncated の印を付ける（プロセスは止めない）。`get` は spill ID のみに制限し、パス指定はエラーで拒否する。`Cargo.lock` を同梱して依存バージョンを固定した
- 簡易実測（2026-12-08、Linux サーバー上の実在出力、`run` の 16,384B 予算）: `dpkg -l` 141,484B → 6,097B（95.7%削減）、`ls -R /usr/share/doc` 132,997B → 5,975B（95.5%）、`journalctl -n 3000` 368,383B → 5,838B（98.4%）。いずれも単発の簡易測定で、環境により変わります
- 未実装（今後のフェーズ）: `fetch` / `websearch` の蒸留、workspace キャッシュ、`--root` フェンス、metrics

## 使い方

```sh
cargo build --release
```

CLI:

```sh
fastsh-linux run 'ls -la /usr/share'          # 単発実行（大出力は自動で蒸留）
fastsh-linux run_batch 'uname -a' 'df -h'     # 並列実行
fastsh-linux get <spill-id> --lines 120-180   # 保存済み出力から行範囲を取得
fastsh-linux get <spill-id> --find ERROR      # 保存済み出力から検索
fastsh-linux get <spill-id> --section '見出し' # セクション単位で取得
fastsh-linux doctor                           # 簡易自己測定
```

MCP サーバー（引数なし、または `mcp`）:

```sh
fastsh-linux mcp   # stdio JSON-RPC
```

公開ツールは本家と同じ **3つだけ** です: `run` / `run_batch` / `session`（start / read / write / kill / list）。

spill ファイルは `~/.cache/fastsh-linux/outputs/`（`XDG_CACHE_HOME` を尊重）に、ディレクトリ 0700 / ファイル 0600 で保存されます。保存のたびに、24時間より古い spill があれば削除されます（次回保存時にまとめて掃除する方式です）。保存先が symlink の場合は安全のため使用を拒否します。`get` で使えるのは spill ID のみで、ファイルパスの直接指定はできません。

## 本家との関係とライセンス

- 本家: [QwinkleTee/fastsh](https://github.com/QwinkleTee/fastsh) — MIT License（Copyright (c) 2026 fastsh contributors）。移植元は commit `57e79e390f929c9c7e908726b9a6d6493b14c919`（v1.1.0）に固定しています
- 本プロジェクト: Apache License 2.0（`LICENSE`）
- コード移植した部分については本家の MIT 表示を保持しています。全文は `LICENSE-MIT-upstream`、由来の切り分けは `NOTICE` と移植台帳 `PORTING.md` に記録しています
- Linux 向けに独自実装した部分（Unix プロセスグループによるランナー等）もあります。ファイルごとの種別は `PORTING.md` が正です
- 移植しなかったもの: 内蔵コマンド50+の再実装（Linux では実コマンドが速いため）、Windows パス変換、Windows 向けインストーラ

## テスト

```sh
cargo test
```
