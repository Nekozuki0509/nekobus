//! 通信の中身の形式(MessagePack)。
//!
//! 項目名と型の情報を含むので、`serde_json::Value`、`flatten`、`untagged` な enum も送れる。
//! `#[serde(default)]` を付けた項目は、片方のサービスだけが知っていても読める。

use rmp_serde::{Serializer, config::BytesMode, decode, encode};
use serde::{Serialize, de::DeserializeOwned};

pub(crate) fn to_vec(value: &(impl Serialize + ?Sized)) -> Result<Vec<u8>, encode::Error> {
    let mut buf = Vec::new();
    let mut serializer = Serializer::new(&mut buf)
        .with_struct_map()
        // `Vec<u8>` を数値の列ではなくバイト列として送る
        .with_bytes(BytesMode::ForceIterables);
    value.serialize(&mut serializer)?;
    Ok(buf)
}

pub(crate) fn from_slice<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, decode::Error> {
    rmp_serde::from_slice(bytes)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use serde::{Deserialize, Serialize};

    use super::*;

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    #[serde(tag = "kind")]
    enum Tagged {
        A { n: u64 },
    }

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    #[serde(untagged)]
    enum Untagged {
        N(u64),
        S(String),
    }

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct Old {
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        note: Option<String>,
        #[serde(flatten)]
        rest: HashMap<String, Untagged>,
    }

    #[derive(Serialize, Deserialize, Debug, PartialEq)]
    struct New {
        name: String,
        #[serde(default)]
        added: u32,
    }

    fn round<T: Serialize + DeserializeOwned>(v: &T) -> T {
        from_slice(&to_vec(v).unwrap()).unwrap()
    }

    #[test]
    fn self_describing_types() {
        let v = Old {
            name: "a".into(),
            note: None,
            rest: HashMap::from([("x".into(), Untagged::N(u64::MAX)), ("y".into(), Untagged::S("s".into()))]),
        };
        assert_eq!(round(&v), v);
        assert_eq!(round(&Tagged::A { n: 1 }), Tagged::A { n: 1 });
        let reply: Result<Vec<u8>, String> = Ok(vec![200; 100]);
        assert_eq!(round(&reply), reply);
        assert!(to_vec(&reply).unwrap().len() < 120);
    }

    #[test]
    fn fields_can_be_added() {
        let new: New =
            from_slice(&to_vec(&Old { name: "a".into(), note: None, rest: HashMap::new() }).unwrap())
                .unwrap();
        assert_eq!(new, New { name: "a".into(), added: 0 });
        let old: Old = from_slice(&to_vec(&New { name: "a".into(), added: 3 }).unwrap()).unwrap();
        assert_eq!(old.name, "a");
    }
}
