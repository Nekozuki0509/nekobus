use nekobus::Share;

mod shown {
    #[derive(Debug, PartialEq)]
    pub enum Rank {
        Normal,
        Vip,
    }
    #[derive(Debug, PartialEq)]
    pub struct Balance {
        pub user: u64,
        pub amount: u64,
        pub rank: Rank,
        pub names: Vec<String>,
        pub first: Option<String>,
        pub r#type: String,
    }
}

#[derive(Clone, Copy, Share)]
#[share(shown::Rank)]
enum Rank {
    Normal,
    #[share(Vip)]
    Special,
}

#[derive(Clone, Share)]
#[share(shown::Balance, first = |a| a.names.first().map(|n| n.to_uppercase()))]
struct Account {
    user: u32,
    #[share(amount)]
    balance: u64,
    rank: Rank,
    names: Vec<String>,
    r#type: &'static str,
    #[share(skip)]
    _memo: String,
}

#[test]
fn copies_renames_and_computes() {
    let mut account = Account {
        user: 1,
        balance: 5,
        rank: Rank::Special,
        names: vec!["a".into(), "b".into()],
        r#type: "t",
        _memo: "内緒".into(),
    };
    // 計算は、項目を移す前に行う
    let expected = shown::Balance {
        user: 1,
        amount: 5,
        rank: shown::Rank::Vip,
        names: vec!["a".into(), "b".into()],
        first: Some("A".into()),
        r#type: "t".into(),
    };
    assert_eq!(shown::Balance::from(account.clone()), expected);
    account.rank = Rank::Normal;
    assert_eq!(shown::Balance::from(account).rank, shown::Rank::Normal);
}
