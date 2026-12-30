//! サービス間通信。NATS と、NATS なしのプロセス内通信を同じ書き方で使う。
//!
//! | 送る側           | 受ける側              | 宛先       | 相手が落ちていたら       |
//! |------------------|-----------------------|------------|--------------------------|
//! | `call()`         | `handle()`            | 1サービス  | 即エラー(返事あり)     |
//! | `send()`         | `handle_job()`        | 1サービス  | 起動後に届く             |
//! | `emit()`         | `on_event()`          | 全サービス | 届かない                 |
//! | `emit_durable()` | `on_durable_event()`  | 全サービス | 起動後に届く             |
//!
//! プロセス内通信では何も保存しないので、プロセスを落とすと未処理分は消える。
//! NATS を使う場合は JetStream を有効にする: `nats-server -a 127.0.0.1 -js -sd ./nats-data`
//!
//! `tracing` の警告とエラー、パニックは、[`SERVICE_REPORT`] のイベントとしても流れる。

mod answer;
mod codec;
mod ctx;
mod error;
mod local;
#[cfg(feature = "nats")]
mod nats;
mod node;
mod report;
mod service;
#[doc(hidden)]
pub mod tx;
mod typed;

pub use answer::{Answer, Fail, TxError};
pub use ctx::Ctx;
pub use error::CallError;
pub use local::LocalBus;
/// 送る型に、宛先と名前を結びつける。名前は型名から決まる(`GetBalance` → `get_balance`)。
///
/// ```
/// use nekobus::{Event, Job, Rpc, ServiceName};
/// use serde::{Deserialize, Serialize};
///
/// enum Name { Bank }
/// impl ServiceName for Name {
///     fn name(&self) -> &'static str { "bank" }
/// }
///
/// #[derive(Serialize, Deserialize, Rpc)]
/// #[rpc(Name::Bank -> u64)] // 返事がなければ `-> ..` を省く
/// struct GetBalance { user: u64 }
///
/// #[derive(Serialize, Deserialize, Job)]
/// #[job(Name::Bank, name = "pay")] // 型名を変えても通信名を変えたくないとき
/// struct PaySalary { user: u64 }
///
/// #[derive(Serialize, Deserialize, Event)]
/// #[event(Name::Bank, durable)] // durable: 落ちているサービスにも起動後に届く
/// struct PaymentDone { user: u64 }
///
/// assert_eq!(GetBalance::OP, "get_balance");
/// assert_eq!(PaySalary::OP, "pay");
/// assert_eq!(PaymentDone::TOPIC, "bank.payment_done");
/// ```
pub use nekobus_macros::{Event, Job, Rpc};
/// 断る理由の型に付ける。[`Answer`] を返す処理の中で、`?` と `.into()` で断れるようになる。
///
/// enum には、理由ごとの関数もできる。文字列は `&str` のまま渡せる。
///
/// ```
/// use nekobus::{Answer, Refusal};
///
/// #[derive(Debug, PartialEq, Refusal)]
/// enum Refusal {
///     AlreadyExists,
///     NotFound { id: String },
///     NotEnough { have: u64, need: u64 },
///     Type(String, Option<u8>),
/// }
///
/// fn find(id: &str) -> Answer<u64, Refusal> {
///     match id {
///         "a" => Err(Refusal::already_exists()),
///         "b" => Err(Refusal::not_enough(1, 2)),
///         "c" => Err(Refusal::r#type("x", None)),
///         _ => None.ok_or_else(|| Refusal::not_found(id)),
///     }
/// }
/// # use nekobus::Fail;
/// # let reason = |id| match find(id) { Err(Fail::Refused(r)) => r, other => panic!("{other:?}") };
/// assert_eq!(reason("a"), Refusal::AlreadyExists);
/// assert_eq!(reason("b"), Refusal::NotEnough { have: 1, need: 2 });
/// assert_eq!(reason("c"), Refusal::Type("x".into(), None));
/// assert_eq!(reason("z"), Refusal::NotFound { id: "z".into() });
/// ```
pub use nekobus_macros::Refusal;
/// [`Ctx::transaction`] で起こり得る失敗を並べた enum に付ける。頼む操作の断る理由と、`Internal(anyhow::Error)` を並べる。
///
/// ```
/// # mod withdraw { #[derive(Debug, nekobus::Refusal)] pub enum Refusal { NotEnough } }
/// # mod give { #[derive(Debug, nekobus::Refusal)] pub enum Refusal { Full } }
/// #[derive(Debug, nekobus::TxError)]
/// enum BuyError {
///     Withdraw(withdraw::Refusal),
///     Give(give::Refusal),
///     Internal(anyhow::Error),
/// }
/// ```
pub use nekobus_macros::TxError;
/// 自分の型から、他のモジュールに見せる型への `From` を作る。
///
/// 同じ名前の項目を写し、見せる型にない項目は渡さない。型が違っても `Into` があれば変換する(`u32` → `u64` など)。
///
/// ```
/// mod common {
///     /// 他のモジュールに見せる型
///     #[derive(nekobus::Shared)]
///     pub struct Balance { pub amount: u64, pub debt: u64, pub can_borrow: bool }
/// }
///
/// #[derive(nekobus::Share)]
/// #[share(common::Balance, can_borrow = |a| a.can_borrow())] // 計算して入れる項目
/// struct Account {
///     debt: u32,
///     #[share(amount)] // 名前が違う項目
///     balance: u64,
///     memo: String, // Balance にないので渡さない
/// }
/// impl Account {
///     fn can_borrow(&self) -> bool { self.debt == 0 }
/// }
///
/// # fn main() {
/// let shown: common::Balance = Account { debt: 0, balance: 5, memo: "内緒".into() }.into();
/// assert_eq!((shown.amount, shown.debt, shown.can_borrow), (5, 0, true));
/// # }
/// ```
///
/// 見せる型の項目を埋められないと、コンパイルエラーになる。
///
/// ```compile_fail
/// mod common {
///     #[derive(nekobus::Shared)]
///     pub struct Balance { pub amount: u64, pub debt: u64 }
/// }
/// #[derive(nekobus::Share)]
/// #[share(common::Balance)]
/// struct Account { amount: u64 }
/// # fn main() {}
/// ```
///
/// 同じ名前でも渡したくない項目には `#[share(skip)]` を付け、代わりの値を計算して入れる。
/// 中身のない enum にも使える。名前が違う variant には `#[share(名前)]` を付ける。
pub use nekobus_macros::Share;
/// 他のモジュールに見せる型に付ける印。[`macro@Share`] の変換先にできる。
pub use nekobus_macros::Shared;
#[doc(hidden)]
pub use nekobus_macros::__share;
pub use report::{Report, SERVICE_REPORT, Severity};
pub use service::{Module, Service};
pub use tx::{Participants, Transaction};
pub use typed::{Event, Job, Rpc, ServiceName};

/// 既定の接続先。
pub const NATS_URL: &str = "nats://127.0.0.1:4222";

/// 環境変数 `NEKOBUS_NATS_URL`。なければ [`NATS_URL`]。
pub fn nats_url() -> String {
    std::env::var("NEKOBUS_NATS_URL").unwrap_or_else(|_| NATS_URL.into())
}

/// 全サービスが起動時に自動で出すイベント。
pub const SERVICE_STARTED: &str = "service.started";

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ServiceStarted {
    pub service: String,
    /// 同じサービスを複数起動したときの区別用(プロセス ID)
    pub instance: u32,
}

/// マクロが使うもの。
#[doc(hidden)]
pub mod __private {
    pub use anyhow::{Error, Result};
}
