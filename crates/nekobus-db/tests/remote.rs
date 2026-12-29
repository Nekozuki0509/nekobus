//! 依頼する側が持つトランザクション。`NEKOBUS_TEST_DB`(root/root)が要る。落とす試験は `NEKOBUS_TEST_NATS` も要る。

use std::{
    process::{Child, Command},
    time::Duration,
};

use nekobus::{Answer, Ctx, Fail, LocalBus, Report, SERVICE_REPORT, Service, TxError};
use nekobus_db::{Db, surrealdb::opt::auth::Root};

#[path = "../examples/tx_shop.rs"]
mod modules;
use modules::*;

async fn client(ns: &str, db: &str) -> Option<Db> {
    let url = std::env::var("NEKOBUS_TEST_DB").ok()?;
    let client = nekobus_db::surrealdb::engine::any::connect(url).await.unwrap();
    client.signin(Root { username: "root".into(), password: "root".into() }).await.unwrap();
    client
        .query(format!("DEFINE NAMESPACE IF NOT EXISTS `{ns}`; USE NS `{ns}`; DEFINE DATABASE IF NOT EXISTS `{db}`;"))
        .await
        .unwrap()
        .check()
        .unwrap();
    client.use_ns(ns).use_db(db).await.unwrap();
    Some(client)
}

/// 起こり得る失敗
#[derive(Debug, TxError)]
enum BuyError {
    Withdraw(Refusal),
    Take(SoldOut),
    Internal(anyhow::Error),
}

fn row(id: &str, count: u64) -> Row {
    Row { id: id.into(), count }
}
async fn money(id: &str) -> u64 {
    ACCOUNTS.get(id).await.unwrap().map_or(0, |r| r.count)
}
async fn stock(id: &str) -> u64 {
    STOCK.get(id).await.unwrap().map_or(0, |r| r.count)
}

#[tokio::test(flavor = "multi_thread")]
async fn requester_holds_the_transaction() {
    let ns = format!("remote-{}", std::process::id());
    let Some(db) = client(&ns, "bank").await else { return };
    BANK.open(db).await.unwrap();
    SHOP.open(client(&ns, "shop").await.unwrap()).await.unwrap();
    let bus = LocalBus::new();
    let mut b = Service::on_bus(&bus, "bank");
    bank(&mut b);
    let mut s = Service::on_bus(&bus, "shop");
    shop(&mut s);
    let ctx = Service::on_bus(&bus, "app").ctx();
    tokio::spawn(b.run());
    tokio::spawn(s.run());
    ACCOUNTS.insert([row("a", 100), row("b", 0)]).await.unwrap();
    STOCK.insert([row("sword", 3)]).await.unwrap();

    // 単独の依頼。書いた後で断っても残らない
    assert_eq!(ctx.request(&Withdraw("a".into(), 10)).await.unwrap(), Ok(90));
    let refused = Err(Refusal::NotEnough { have: 90, need: 999 });
    assert_eq!(ctx.request(&Withdraw("a".into(), 999)).await.unwrap(), refused);
    assert_eq!(money("a").await, 90);

    // 読んだ結果で次を決める
    let moved: anyhow::Result<u64> = ctx.transaction(Name::Bank, async |bank| {
        let half = bank.request(&Balance("a".into())).await? / 2;
        bank.request(&Withdraw("a".into(), half)).await?;
        bank.request(&Deposit("b".into(), half)).await?;
        assert_eq!(money("b").await, 0); // 確定するまで、外からは見えない
        Ok(half)
    }).await;
    assert_eq!(moved.unwrap(), 45);
    assert_eq!((money("a").await, money("b").await), (45, 45));

    // 途中で断られたら、先の分も取り消す。理由は型で取り出せる
    let refused: Answer<(), Refusal> = ctx
        .transaction(Name::Bank, async |bank| {
            bank.request(&Deposit("b".into(), 5)).await?;
            bank.request(&Withdraw("a".into(), 999)).await?;
            Ok(())
        })
        .await;
    assert!(matches!(refused, Err(Fail::Refused(Refusal::NotEnough { have: 45, need: 999 }))), "{refused:?}");
    // 失敗を無視して Ok を返しても、確定しない
    let ignored = ctx.transaction(Name::Bank, async |bank| {
        bank.request(&Deposit("b".into(), 5)).await?;
        let _ = bank.request(&Withdraw("x".into(), 1)).await;
        anyhow::Ok(())
    });
    assert!(ignored.await.unwrap_err().to_string().contains("取り消しました"));
    // 依頼する側の都合でやめる
    let quit = ctx.transaction(Name::Bank, async |bank| {
        bank.request(&Deposit("b".into(), 5)).await?;
        anyhow::bail!("やめる");
        #[allow(unreachable_code)]
        anyhow::Ok(())
    });
    assert_eq!(quit.await.unwrap_err().to_string(), "やめる");
    let wrong = ctx.transaction(Name::Bank, async |tx| tx.request(&Take("sword".into(), 1)).await);
    let wrong: Answer<u64, SoldOut> = wrong.await;
    assert!(wrong.unwrap_err().to_string().contains("1つ目の引数"));
    assert_eq!((money("a").await, money("b").await), (45, 45));

    // 同時に行っても失われない
    let add = |ctx: Ctx| async move {
        ctx.transaction(Name::Bank, async |bank| {
            let now = bank.request(&Balance("b".into())).await?;
            bank.request(&Deposit("b".into(), 1)).await?;
            anyhow::Ok(now)
        })
        .await
    };
    for t in (0..12).map(|_| tokio::spawn(add(ctx.clone()))).collect::<Vec<_>>() {
        t.await.unwrap().unwrap();
    }
    assert_eq!(money("b").await, 57);

    // 2つのサービス。逆の順で書いても止まらない
    async fn buy(ctx: Ctx, bank_first: bool) -> Result<(), BuyError> {
        let services = if bank_first { [Name::Bank, Name::Shop] } else { [Name::Shop, Name::Bank] };
        ctx.transaction(services, async |tx| {
            if bank_first {
                tx.request(&Withdraw("a".into(), 10)).await?;
                tx.request(&Take("sword".into(), 1)).await?;
            } else {
                tx.request(&Take("sword".into(), 1)).await?;
                tx.request(&Withdraw("a".into(), 10)).await?;
            }
            Ok(())
        })
        .await
    }
    let tasks: Vec<_> = (0..6).map(|i| tokio::spawn(buy(ctx.clone(), i % 2 == 0))).collect();
    let mut bought = 0;
    for t in tasks {
        match t.await.unwrap() {
            Ok(()) => bought += 1,
            Err(BuyError::Take(SoldOut::Gone { left: 0 })) => {}
            Err(BuyError::Withdraw(reason)) => panic!("{reason:?}"),
            Err(BuyError::Take(reason)) => panic!("{reason:?}"),
            Err(BuyError::Internal(e)) => panic!("{e:#}"),
        }
    }
    assert_eq!((bought, money("a").await, stock("sword").await), (3, 15, 0));

    // 独占している間、普通の書き込みは待ち、読み取りは待たない
    let held = tokio::spawn({
        let ctx = ctx.clone();
        async move {
            ctx.transaction([Name::Bank, Name::Shop], async |tx| {
                tx.request(&Deposit("b".into(), 1)).await?;
                tokio::time::sleep(Duration::from_millis(800)).await;
                anyhow::Ok(())
            })
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let start = std::time::Instant::now();
    money("b").await;
    assert!(start.elapsed() < Duration::from_millis(200));
    ACCOUNTS.update("b", |r| r.count += 1).await.unwrap();
    assert!(start.elapsed() > Duration::from_millis(300));
    held.await.unwrap().unwrap();
    assert_eq!(money("b").await, 59);

    // 依頼する側のタスクが止められたら、すぐ放す
    let stuck = tokio::spawn({
        let ctx = ctx.clone();
        async move {
            ctx.transaction([Name::Bank, Name::Shop], async |tx| {
                tx.request(&Deposit("b".into(), 100)).await?;
                std::future::pending::<()>().await;
                anyhow::Ok(())
            })
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    stuck.abort();
    let start = std::time::Instant::now();
    ACCOUNTS.update("b", |r| r.count += 1).await.unwrap();
    assert!(start.elapsed() < Duration::from_secs(2), "{:?}", start.elapsed());
    assert_eq!(money("b").await, 60);

    // 間が空きすぎると、期限切れになる
    let slow = ctx.transaction(Name::Bank, async |bank| {
        bank.request(&Deposit("b".into(), 100)).await?;
        tokio::time::sleep(Duration::from_secs(6)).await;
        bank.request(&Deposit("b".into(), 100)).await?;
        anyhow::Ok(())
    });
    assert!(slow.await.unwrap_err().to_string().contains("期限切れ"));
    assert_eq!(money("b").await, 60);

    // 取り消し忘れになる書き方は、確定させない
    let e = BANK.transaction(async |_| anyhow::Ok(Err::<(), _>("断る"))).await.unwrap_err();
    assert!(e.to_string().contains("Ok(Err(..))"), "{e}");
}

// ───────────── 落とす ─────────────

struct Module(Child);
impl Drop for Module {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Module {
    async fn crashed(&mut self) {
        while self.0.try_wait().unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

struct World {
    prefix: String,
    nats: String,
    url: String,
    ctx: Ctx,
    bank: Db,
    shop: Db,
    reports: tokio::sync::mpsc::UnboundedReceiver<Report>,
}

impl World {
    async fn new(name: &str) -> Option<Self> {
        let nats = std::env::var("NEKOBUS_TEST_NATS").ok()?;
        let url = std::env::var("NEKOBUS_TEST_DB").ok()?;
        let prefix = format!("{name}-{}", std::process::id());
        let (bank, shop) = (client(&prefix, "bank").await?, client(&prefix, "shop").await?);
        let mut app = Service::nats(&prefix, "app", &nats).await.unwrap();
        let (tx, reports) = tokio::sync::mpsc::unbounded_channel();
        app.on_durable_event(SERVICE_REPORT, move |_, r: Report| {
            let tx = tx.clone();
            async move { Ok(tx.send(r)?) }
        });
        let ctx = app.ctx();
        tokio::spawn(app.run());
        Some(Self { prefix, nats, url, ctx, bank, shop, reports })
    }

    async fn start(&self, name: &str, fault: &str) -> Module {
        let exe = std::env::current_exe().unwrap();
        // 置き場所は cargo の版で違う
        let exe = exe.ancestors().map(|dir| dir.join("examples/tx_shop")).find(|p| p.is_file()).unwrap();
        let child = Command::new(exe)
            .args([name, &self.prefix, &self.nats, &self.url, &self.prefix])
            .env("NEKOBUS_DB_FAULT", fault)
            .spawn()
            .unwrap();
        let module = Module(child);
        // 受け付け始めるまで待つ
        for _ in 0..100 {
            if self.ctx.call::<bool>(name, "__tx.ping", &"").await.is_ok() {
                return module;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("{name} が起動しない");
    }

    async fn set(&self, db: &Db, id: &str, count: u64) {
        db.query("UPSERT type::record('row', $id) SET count = $count")
            .bind(("id", id.to_string()))
            .bind(("count", count))
            .await
            .unwrap()
            .check()
            .unwrap();
    }

    async fn count(&self, db: &Db, id: &str) -> u64 {
        let sql = "RETURN type::record('row', $id).count";
        db.query(sql).bind(("id", id.to_string())).await.unwrap().take::<Option<u64>>(0).unwrap().unwrap()
    }

    async fn buy(&self) -> anyhow::Result<()> {
        self.ctx
            .transaction([Name::Bank, Name::Shop], async |tx| {
                tx.request(&Withdraw("a".into(), 10)).await?;
                tx.request(&Take("sword".into(), 1)).await?;
                Ok(())
            })
            .await
    }

    async fn eventually(&self, bank: u64, shop: u64) {
        let mut now = (0, 0);
        for _ in 0..150 {
            now = (self.count(&self.bank, "a").await, self.count(&self.shop, "sword").await);
            if now == (bank, shop) {
                // 二重に反映されないことも見る
                tokio::time::sleep(Duration::from_secs(6)).await;
                assert_eq!((self.count(&self.bank, "a").await, self.count(&self.shop, "sword").await), now);
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("揃わない: {now:?}");
    }
}

/// 最初のサービスが、確定した直後に落ちる。
#[tokio::test(flavor = "multi_thread")]
async fn first_service_crashes_after_commit() {
    let Some(w) = World::new("crash1").await else { return };
    let shop = w.start("shop", "").await;
    let mut bank = w.start("bank", "after_first_commit").await;
    w.set(&w.bank, "a", 100).await;
    w.set(&w.shop, "sword", 3).await;
    let buying = async {
        // 依頼した側にも、確定したと伝わる(起動し直してから聞けるので)
        w.buy().await.unwrap();
    };
    let restart = async {
        bank.crashed().await;
        assert_eq!((w.count(&w.bank, "a").await, w.count(&w.shop, "sword").await), (90, 3)); // 片方だけ
        w.start("bank", "").await
    };
    let ((), _bank) = tokio::join!(buying, restart);
    w.eventually(90, 2).await;
    drop(shop);
}

/// 後のサービスが、確定する直前に落ちる。
#[tokio::test(flavor = "multi_thread")]
async fn second_service_crashes_before_commit() {
    let Some(w) = World::new("crash2").await else { return };
    let mut shop = w.start("shop", "before_finish").await;
    let _bank = w.start("bank", "").await;
    w.set(&w.bank, "a", 100).await;
    w.set(&w.shop, "sword", 3).await;
    w.buy().await.unwrap(); // 確定はしているので成功
    shop.crashed().await;
    assert_eq!((w.count(&w.bank, "a").await, w.count(&w.shop, "sword").await), (90, 3));
    let _shop = w.start("shop", "").await;
    w.eventually(90, 2).await;
}

/// 落ちている間に状況が変わり、やり直せない。
#[tokio::test(flavor = "multi_thread")]
async fn refused_after_a_crash_is_reported() {
    let Some(mut w) = World::new("crash3").await else { return };
    let mut shop = w.start("shop", "before_finish").await;
    let _bank = w.start("bank", "").await;
    w.set(&w.bank, "a", 100).await;
    w.set(&w.shop, "sword", 1).await;
    w.buy().await.unwrap();
    shop.crashed().await;
    w.set(&w.shop, "sword", 0).await;
    let _shop = w.start("shop", "").await;
    let report = async {
        loop {
            let report = w.reports.recv().await.unwrap();
            if report.text.contains("手で直してください") {
                return report;
            }
        }
    };
    let report = tokio::time::timeout(Duration::from_secs(20), report).await.unwrap();
    assert_eq!(report.service, "bank");
    assert!(report.text.contains(r#"shop.take ["sword",1]"#) && report.text.contains("Gone"), "{}", report.text);
    w.eventually(90, 0).await;
}

/// 確定する前に落ちたら、どちらにも残らない。
#[tokio::test(flavor = "multi_thread")]
async fn crash_before_commit_leaves_nothing() {
    let Some(w) = World::new("crash4").await else { return };
    let _shop = w.start("shop", "").await;
    let mut bank = w.start("bank", "").await;
    w.set(&w.bank, "a", 100).await;
    w.set(&w.shop, "sword", 3).await;
    let kill = std::sync::Mutex::new(Some(&mut bank.0));
    let result = w
        .ctx
        .transaction([Name::Bank, Name::Shop], async |tx| {
            tx.request(&Withdraw("a".into(), 10)).await?;
            tx.request(&Take("sword".into(), 1)).await?;
            if let Some(bank) = kill.lock().unwrap().take() {
                bank.kill().unwrap();
                bank.wait().unwrap();
            }
            anyhow::Ok(())
        })
        .await;
    assert!(result.is_err());
    let _bank = w.start("bank", "").await;
    w.eventually(100, 3).await;
    w.buy().await.unwrap();
    w.eventually(90, 2).await;
}
