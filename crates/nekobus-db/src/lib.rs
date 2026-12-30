//! モジュールごとの SurrealDB への接続と、テーブルの読み書き。
//!
//! プロジェクト名を Namespace、モジュール名を、データベース名とそのデータベース専用のユーザー名にする。
//! テーブルは構造体で定義し、起動時に列と索引の定義を適用する。
//!
//! ```no_run
//! use nekobus_db::{Database, Table, record};
//!
//! #[record]
//! #[derive(Debug, Clone, Default)]
//! pub struct Account {
//!     #[key]
//!     pub user: String,
//!     #[index]
//!     pub balance: u64,
//!     #[default(0)]
//!     pub debt: u64,
//! }
//!
//! pub static DB: Database = Database::new().table::<Account>();
//! pub static ACCOUNTS: Table<Account> = Table::new(&DB);
//!
//! # async fn f() -> anyhow::Result<()> {
//! DB.connect("myproj", "bank").await?;
//! ACCOUNTS.upsert("1", |a| a.balance += 100).await?;
//! let rich = ACCOUNTS.filter(Account::BALANCE.gt(50)).order_desc(Account::BALANCE).limit(10).await?;
//! ACCOUNTS.filter(Account::DEBT.gt(0)).set(Account::DEBT, Account::DEBT + 10).await?;
//! # Ok(()) }
//! ```

mod column;
mod connect;
mod database;
mod expr;
mod link;
mod query;
mod remote;
pub mod schema;
mod table;

pub use column::{ColumnType, Key, Numeric};
pub use connect::{Config, Db, connect};
pub use database::{Database, Tx};
pub use expr::{Column, Expr, IntoExpr, count, raw};
pub use link::{Fetch, Link, LinkType};
pub use nekobus_db_macros::{record, value};
pub use query::{Columns, Grouped, Query, Selected, Update};
pub use remote::{ServeTx, TxHandler};
pub use surrealdb;
pub use surrealdb::types::{Bytes, Datetime, Decimal, Uuid};
pub use table::{Change, Record, Table, TableIn};

/// マクロが使うもの。
#[doc(hidden)]
pub mod __private {
    pub use crate::column::{enum_sql, field, insert, object, object_sql, to_sql, unknown};
    pub use anyhow::Result;
    pub use surrealdb::types::{Object, RecordIdKey, Value};
}
