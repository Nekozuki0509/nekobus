//! 実際の SurrealDB に対する確認。
//! `NEKOBUS_TEST_DB=ws://127.0.0.1:8000`(root / root で起動)がないときは何もしない。

use nekobus_db::{Config, surrealdb};
use surrealdb::{engine::any, opt::auth::Root, types::SurrealValue};

#[derive(Debug, Clone, PartialEq, SurrealValue)]
#[surreal(crate = "nekobus_db::surrealdb::types")]
struct Row {
    n: u32,
}

#[tokio::test(flavor = "multi_thread")]
async fn module_user_sees_only_its_database() -> anyhow::Result<()> {
    let Ok(url) = std::env::var("NEKOBUS_TEST_DB") else {
        return Ok(());
    };
    let root = any::connect(url.as_str()).await?;
    root.signin(Root { username: "root".into(), password: "root".into() }).await?;
    root.query("DEFINE NAMESPACE IF NOT EXISTS test").await?.check()?;
    root.use_ns("test").await?;
    for module in ["alpha", "beta"] {
        root.query(format!("DEFINE DATABASE IF NOT EXISTS {module}")).await?.check()?;
        root.use_db(module).await?;
        root.query(format!(
            "DEFINE USER OVERWRITE {module} ON DATABASE PASSWORD 'pw-{module}' ROLES EDITOR;
             UPSERT row:secret SET n = 7;"
        ))
        .await?
        .check()?;
    }

    let config =
        |password: &str| Config { url: url.clone(), password: password.into() };
    let alpha = config("pw-alpha").connect("test", "alpha").await?;
    let _: Option<Row> = alpha.upsert(("row", "mine")).content(Row { n: 1 }).await?;
    let mine: Option<Row> = alpha.select(("row", "mine")).await?;
    assert_eq!(mine, Some(Row { n: 1 }));

    // 他のモジュールのデータベースは読めない
    if alpha.use_db("beta").await.is_ok() {
        let other: surrealdb::Result<Option<Row>> = alpha.select(("row", "secret")).await;
        assert!(!matches!(other, Ok(Some(_))), "beta が読めた: {other:?}");
    }

    assert!(config("wrong").connect("test", "alpha").await.is_err());
    Ok(())
}
