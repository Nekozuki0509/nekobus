//! `#[derive(Rpc)]`、`#[derive(Job)]`、`#[derive(Event)]`。

use proc_macro2::TokenStream as Tokens;
use quote::quote;
use syn::{
    DeriveInput, Error, Ident, LitStr, Path, Result, Token, Type,
    ext::IdentExt,
    parse::{Parse, ParseStream},
};

#[derive(Clone, Copy, PartialEq)]
pub enum Kind {
    Rpc,
    Job,
    Event,
}

/// `Service::Bank -> Balance, name = "get_balance"`
struct Args {
    service: Path,
    res: Option<Type>,
    name: Option<LitStr>,
    durable: Option<Ident>,
}

impl Parse for Args {
    fn parse(input: ParseStream) -> Result<Self> {
        let service = input.parse()?;
        let mut args = Self { service, res: None, name: None, durable: None };
        if input.peek(Token![->]) {
            input.parse::<Token![->]>()?;
            args.res = Some(input.parse()?);
        }
        while !input.is_empty() {
            input.parse::<Token![,]>()?;
            if input.is_empty() {
                break;
            }
            let key: Ident = input.parse()?;
            match key.to_string().as_str() {
                "name" => {
                    input.parse::<Token![=]>()?;
                    args.name = Some(input.parse()?);
                }
                "durable" => args.durable = Some(key),
                _ => return Err(Error::new(key.span(), "使えるのは name = \"..\" と durable です")),
            }
        }
        Ok(args)
    }
}

pub fn expand(kind: Kind, item: DeriveInput) -> Result<Tokens> {
    let me = &item.ident;
    if !item.generics.params.is_empty() {
        return Err(Error::new(me.span(), "型引数は使えません"));
    }
    let (word, example) = match kind {
        Kind::Rpc => ("rpc", "#[rpc(Service::Bank -> Balance)]"),
        Kind::Job => ("job", "#[job(Service::Bank)]"),
        Kind::Event => ("event", "#[event(Service::Bank)]"),
    };
    let mut attrs = item.attrs.iter().filter(|a| a.path().is_ident(word));
    let Some(attr) = attrs.next() else {
        return Err(Error::new(me.span(), format!("{example} のように、サービスを書いてください")));
    };
    if let Some(extra) = attrs.next() {
        return Err(Error::new_spanned(extra, format!("#[{word}(..)] は1つだけです")));
    }
    let Args { service, res, name, durable } = attr.parse_args()?;
    if let Some(res) = res.as_ref().filter(|_| kind != Kind::Rpc) {
        return Err(Error::new_spanned(res, "返事があるのは Rpc だけです"));
    }
    if let Some(durable) = durable.as_ref().filter(|_| kind != Kind::Event) {
        return Err(Error::new(durable.span(), "durable は Event だけに付けます"));
    }

    let name = match name {
        Some(name) if name.value().is_empty() => return Err(Error::new(name.span(), "名前が空です")),
        Some(name) => name.value(),
        None => snake(&me.unraw().to_string()),
    };
    Ok(match kind {
        Kind::Rpc => {
            let res = res.unwrap_or_else(|| syn::parse_quote!(()));
            let (p, r) = (quote!(::nekobus::__private), quote!(::core::result::Result));
            let body = match refusable(&res) {
                Some((ok, refusal)) => quote! {
                    type Reply = ::nekobus::Answer<#ok, #refusal>;
                    fn settle(reply: Self::Reply) -> #p::Result<#res> {
                        match reply {
                            #r::Ok(value) => #r::Ok(#r::Ok(value)),
                            #r::Err(::nekobus::Fail::Refused(reason)) => #r::Ok(#r::Err(reason)),
                            #r::Err(::nekobus::Fail::Internal(error)) => #r::Err(error),
                        }
                    }
                    fn open(res: #p::Result<#res>) -> Self::Reply {
                        res?.map_err(::nekobus::Fail::Refused)
                    }
                    fn check(reply: &Self::Reply) -> #r<(), ::core::option::Option<&#p::Error>> {
                        reply.as_ref().map(|_| ()).map_err(::nekobus::TxError::internal)
                    }
                },
                None => quote! {
                    type Reply = #p::Result<#res>;
                    fn settle(reply: Self::Reply) -> #p::Result<#res> {
                        reply
                    }
                    fn open(res: #p::Result<#res>) -> Self::Reply {
                        res
                    }
                    fn check(reply: &Self::Reply) -> #r<(), ::core::option::Option<&#p::Error>> {
                        reply.as_ref().map(|_| ()).map_err(::core::option::Option::Some)
                    }
                },
            };
            quote! {
                #[automatically_derived]
                impl ::nekobus::Rpc for #me {
                    const SERVICE: &'static dyn ::nekobus::ServiceName = &#service;
                    const OP: &'static str = #name;
                    type Res = #res;
                    #body
                }
            }
        }
        Kind::Job => quote! {
            #[automatically_derived]
            impl ::nekobus::Job for #me {
                const SERVICE: &'static dyn ::nekobus::ServiceName = &#service;
                const OP: &'static str = #name;
            }
        },
        Kind::Event => {
            // 全サービスで共通の名前なので、サービス名を付ける
            let owner = service.segments.last().map(|s| snake(&s.ident.unraw().to_string()));
            let topic = format!("{}.{name}", owner.unwrap_or_default());
            let durable = durable.is_some();
            quote! {
                #[automatically_derived]
                impl ::nekobus::Event for #me {
                    const TOPIC: &'static str = #topic;
                    const DURABLE: bool = #durable;
                }
                // 書き間違えたサービスに気付けるようにする
                const _: &'static dyn ::nekobus::ServiceName = &#service;
            }
        }
    })
}

/// `Result<Account, Refusal>` なら、その2つの型。
fn refusable(res: &Type) -> Option<(&Type, &Type)> {
    let Type::Path(path) = res else { return None };
    let last = path.path.segments.last().filter(|s| s.ident == "Result")?;
    let syn::PathArguments::AngleBracketed(args) = &last.arguments else { return None };
    let mut types = args.args.iter().filter_map(|a| match a {
        syn::GenericArgument::Type(t) => Some(t),
        _ => None,
    });
    Some((types.next()?, types.next()?))
}

/// `GetBalance` → `get_balance`、`HTTPStatus` → `http_status`
pub fn snake(name: &str) -> String {
    let chars: Vec<char> = name.chars().collect();
    let mut out = String::new();
    for (i, c) in chars.iter().enumerate() {
        let after_word = i > 0 && !chars[i - 1].is_uppercase() && chars[i - 1] != '_';
        let before_word =
            i > 0 && chars[i - 1].is_uppercase() && chars.get(i + 1).is_some_and(|n| n.is_lowercase());
        if c.is_uppercase() && (after_word || before_word) {
            out.push('_');
        }
        out.extend(c.to_lowercase());
    }
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn snake() {
        for (from, to) in [("GetBalance", "get_balance"), ("HTTPStatus", "http_status"), ("A", "a"), ("Get2D", "get2_d")] {
            assert_eq!(super::snake(from), to);
        }
    }
}
