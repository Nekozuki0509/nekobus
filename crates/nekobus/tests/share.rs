use nekobus::{Share, Shared};

mod shown {
    use super::Shared;

    #[derive(Debug, PartialEq, Shared)]
    pub enum Rank {
        Normal,
        Vip,
    }
    #[derive(Debug, PartialEq, Shared)]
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
    _memo: String,
}

/// 同じ名前の型があっても、フォルダが違えば混ざらない。`pub use` や別名を通しても使える。
mod other {
    mod rpc {
        #[derive(Debug, PartialEq, nekobus::Shared)]
        pub struct Balance {
            pub user: String,
        }
    }
    pub use rpc::*;
}
use other::Balance as Other;

#[derive(Share)]
#[share(Other, user = |s| s.user.to_string())]
struct Small {
    user: u32,
}

#[test]
fn renamed_and_computed_over_the_same_name() {
    assert_eq!(Other::from(Small { user: 3 }), Other { user: "3".into() });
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
