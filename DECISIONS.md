# 実装中に決めたこと

- NATS の subject・stream 名・中身の形式(postcard)は元の共通ライブラリのまま。古いサービスと混在できる。
- ハンドラの第1引数は `async_nats::Client` ではなく `Ctx`。
- 自分宛ての `call` は通信路を通さず直接実行する(起動前でも呼べる)。
- `call` の標準の待ち時間は10秒。
- 読めないジョブは再配送せず破棄する。
- `ordered_jobs()` はサービスのジョブ全体に効く(consumer の `max_ack_pending = 1`)。
- プロセス内通信のイベントは、`run` の前でも登録済みのハンドラに届く。
- crates.io には公開しない(`publish = false`)。
