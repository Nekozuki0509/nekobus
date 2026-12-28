//! モジュールごとの SurrealDB への接続。
//!
//! モジュール名を、データベース名とそのデータベース専用のユーザー名にする。
//! テーブル定義やクエリは、データを管轄するモジュール側に置く。
//!
//! ```no_run
//! # async fn f() -> anyhow::Result<()> {
//! let db = nekobus_db::connect("werewolf").await?;
//! # Ok(()) }
//! ```

use anyhow::Context as _;
use serde::Deserialize;
use surrealdb::{
    Surreal,
    engine::any::{self, Any},
    opt::auth::Database,
};

pub use surrealdb;

/// 接続済みのクライアント。SDK のものをそのまま使う。
pub type Db = Surreal<Any>;

const URL: &str = "ws://127.0.0.1:8000";
const NAMESPACE: &str = "neko";

/// 接続先とパスワード。設定ファイルの一部としても読める。
#[derive(Clone, Deserialize)]
pub struct Config {
    #[serde(default = "default_url")]
    pub url: String,
    #[serde(default = "default_namespace")]
    pub namespace: String,
    pub password: String,
}

fn default_url() -> String {
    URL.into()
}

fn default_namespace() -> String {
    NAMESPACE.into()
}

impl Config {
    /// 環境変数 `NEKOBUS_DB_URL`、`NEKOBUS_DB_NS`、`NEKOBUS_DB_PASSWORD` から読む。
    pub fn from_env() -> anyhow::Result<Self> {
        let var = |name: &str| std::env::var(name).ok();
        Ok(Self {
            url: var("NEKOBUS_DB_URL").unwrap_or_else(default_url),
            namespace: var("NEKOBUS_DB_NS").unwrap_or_else(default_namespace),
            password: var("NEKOBUS_DB_PASSWORD").context("環境変数 NEKOBUS_DB_PASSWORD がありません")?,
        })
    }

    /// `module` のデータベースに、同じ名前のユーザーでサインインする。
    pub async fn connect(&self, module: &str) -> anyhow::Result<Db> {
        let db = any::connect(self.url.as_str())
            .await
            .with_context(|| format!("DB に接続できません: {}", self.url))?;
        db.signin(Database {
            namespace: self.namespace.clone(),
            database: module.into(),
            username: module.into(),
            password: self.password.clone(),
        })
        .await
        .with_context(|| format!("DB にサインインできません: {module}"))?;
        db.use_ns(self.namespace.as_str()).use_db(module).await?;
        Ok(db)
    }
}

/// 環境変数の設定で [`Config::connect`] する。
pub async fn connect(module: &str) -> anyhow::Result<Db> {
    Config::from_env()?.connect(module).await
}
