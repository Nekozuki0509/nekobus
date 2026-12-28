//! モジュールごとの SurrealDB への接続。
//!
//! プロジェクト名を Namespace、モジュール名を、データベース名とそのデータベース専用のユーザー名にする。
//! テーブル定義やクエリは、データを管轄するモジュール側に置く。
//!
//! ```no_run
//! # async fn f() -> anyhow::Result<()> {
//! let db = nekobus_db::connect("myproj", "werewolf").await?;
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

/// 接続先とパスワード。設定ファイルの一部としても読める。
#[derive(Clone, Deserialize)]
pub struct Config {
    #[serde(default = "default_url")]
    pub url: String,
    pub password: String,
}

fn default_url() -> String {
    URL.into()
}

impl Config {
    /// 環境変数 `NEKOBUS_DB_URL`、`NEKOBUS_DB_PASSWORD` から読む。
    pub fn from_env() -> anyhow::Result<Self> {
        let var = |name: &str| std::env::var(name).ok();
        Ok(Self {
            url: var("NEKOBUS_DB_URL").unwrap_or_else(default_url),
            password: var("NEKOBUS_DB_PASSWORD").context("環境変数 NEKOBUS_DB_PASSWORD がありません")?,
        })
    }

    /// Namespace `project` の `module` のデータベースに、同じ名前のユーザーでサインインする。
    pub async fn connect(&self, project: &str, module: &str) -> anyhow::Result<Db> {
        let db = any::connect(self.url.as_str())
            .await
            .with_context(|| format!("DB に接続できません: {}", self.url))?;
        db.signin(Database {
            namespace: project.into(),
            database: module.into(),
            username: module.into(),
            password: self.password.clone(),
        })
        .await
        .with_context(|| format!("DB にサインインできません: {project}/{module}"))?;
        db.use_ns(project).use_db(module).await?;
        Ok(db)
    }
}

/// 環境変数の設定で [`Config::connect`] する。
pub async fn connect(project: &str, module: &str) -> anyhow::Result<Db> {
    Config::from_env()?.connect(project, module).await
}
