//! Fails when the trader could decide without a priced cost: an `Admitted` or `AdmittedDelta` built outside its
//! admission or unbound to the name it priced, a want that adds exposure without a licence, a decide or session
//! without the cost model, or a paper licence the broker did not attest.
#![expect(
    clippy::wildcard_enum_match_arm,
    reason = "`syn`'s enums are non-exhaustive, so a catch-all arm is required"
)]

use std::path::{Path, PathBuf};

use syn::visit::{self, Visit};

/// Where `Admitted` is built, by `Expected::admit` alone.
const ADMISSION: &str = "common/cost/admission.rs";

/// Where `Paper::attested` may be called outside tests: the paper account's attestation.
const BROKER: &str = "broker.rs";

fn rust_files(directory: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(directory).expect("directory reads") {
        let path = entry.expect("entry reads").path();
        if path.is_dir() {
            files.extend(rust_files(&path));
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
    files.sort();
    files
}

fn is_test_only(attributes: &[syn::Attribute]) -> bool {
    attributes.iter().any(|attribute| {
        attribute.path().is_ident("cfg")
            && attribute
                .parse_args::<syn::Expr>()
                .is_ok_and(|expression| quote_like(&expression).contains("test"))
    })
}

fn quote_like(expression: &syn::Expr) -> String {
    match expression {
        syn::Expr::Path(path) => path
            .path
            .segments
            .iter()
            .map(|segment| segment.ident.to_string())
            .collect(),
        syn::Expr::Call(call) => call.args.iter().map(quote_like).collect(),
        _ => String::new(),
    }
}

/// Every struct literal of `Admitted`, `AdmittedDelta` or `Expected`, and every `Deserialize` derived on one, which
/// builds it from any bytes, and every call of `Paper::attested` or `Paper`'s constructor outside test-only items.
#[derive(Default)]
struct Builders {
    admitted: usize,
    admitted_delta: usize,
    expected: usize,
    attested: usize,
}

impl<'ast> Visit<'ast> for Builders {
    fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
        if !is_test_only(&item.attrs) {
            visit::visit_item_mod(self, item);
        }
    }

    fn visit_item_fn(&mut self, item: &'ast syn::ItemFn) {
        if !is_test_only(&item.attrs) {
            visit::visit_item_fn(self, item);
        }
    }

    fn visit_impl_item_fn(&mut self, item: &'ast syn::ImplItemFn) {
        if !is_test_only(&item.attrs) {
            visit::visit_impl_item_fn(self, item);
        }
    }

    fn visit_item_struct(&mut self, item: &'ast syn::ItemStruct) {
        let deserialized = item.attrs.iter().any(|attribute| {
            attribute.path().is_ident("derive")
                && attribute
                    .parse_args_with(
                        syn::punctuated::Punctuated::<syn::Path, syn::Token![,]>::parse_terminated,
                    )
                    .is_ok_and(|derived| {
                        derived.iter().any(|path| {
                            path.segments
                                .last()
                                .is_some_and(|segment| segment.ident == "Deserialize")
                        })
                    })
        });
        if deserialized {
            match item.ident.to_string().as_str() {
                "Admitted" => self.admitted += 1,
                "AdmittedDelta" => self.admitted_delta += 1,
                "Expected" => self.expected += 1,
                _ => {}
            }
        }
        visit::visit_item_struct(self, item);
    }

    fn visit_expr_struct(&mut self, expression: &'ast syn::ExprStruct) {
        if expression
            .path
            .segments
            .last()
            .is_some_and(|segment| segment.ident == "Admitted")
        {
            self.admitted += 1;
        }
        if expression
            .path
            .segments
            .last()
            .is_some_and(|segment| segment.ident == "AdmittedDelta")
        {
            self.admitted_delta += 1;
        }
        if expression
            .path
            .segments
            .last()
            .is_some_and(|segment| segment.ident == "Expected")
        {
            self.expected += 1;
        }
        visit::visit_expr_struct(self, expression);
    }

    fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
        if let syn::Expr::Path(function) = call.func.as_ref() {
            let names: Vec<String> = function
                .path
                .segments
                .iter()
                .map(|segment| segment.ident.to_string())
                .collect();
            // The tuple constructor is private, but a child module of `strategy` could still call it; a path through
            // a module rather than a type (`Licence::Paper`) names it.
            let constructor = match names.as_slice() {
                [.., parent, last] => last == "Paper" && parent.starts_with(char::is_lowercase),
                [last] => last == "Paper",
                [] => false,
            };
            if constructor || names.ends_with(&["Paper".to_string(), "attested".to_string()]) {
                self.attested += 1;
            }
        }
        visit::visit_expr_call(self, call);
    }
}

/// Each file's count of `Admitted` literals and `Paper::attested` calls outside tests, by path under `src/`.
fn builders(source: &str) -> Builders {
    let mut builders = Builders::default();
    builders.visit_file(&syn::parse_file(source).expect("source parses"));
    builders
}

fn source(relative: &str) -> syn::File {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .join(relative);
    syn::parse_file(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn type_names(ty: &syn::Type) -> String {
    match ty {
        syn::Type::Path(path) => path
            .path
            .segments
            .iter()
            .map(|segment| segment.ident.to_string())
            .collect::<Vec<_>>()
            .join("::"),
        syn::Type::Reference(reference) => type_names(&reference.elem),
        _ => String::new(),
    }
}

fn argument_types(signature: &syn::Signature) -> Vec<String> {
    signature
        .inputs
        .iter()
        .filter_map(|input| match input {
            syn::FnArg::Typed(typed) => Some(type_names(&typed.ty)),
            syn::FnArg::Receiver(_) => None,
        })
        .collect()
}

#[test]
fn test_only_the_admission_builds_an_admitted_and_only_the_broker_attests_paper() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut admitted = Vec::new();
    let mut admitted_delta = Vec::new();
    let mut expected = Vec::new();
    let mut attested = Vec::new();
    let files = rust_files(&root);
    for file in &files {
        let relative = file
            .strip_prefix(&root)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let found = builders(&std::fs::read_to_string(file).unwrap());
        if found.admitted > 0 {
            admitted.push((relative.clone(), found.admitted));
        }
        if found.admitted_delta > 0 {
            admitted_delta.push((relative.clone(), found.admitted_delta));
        }
        if found.expected > 0 {
            expected.push((relative.clone(), found.expected));
        }
        if found.attested > 0 {
            attested.push((relative, found.attested));
        }
    }
    println!("checked {} files", files.len());
    assert!(files.len() > 50, "only {} files found", files.len());
    assert_eq!(admitted, [(ADMISSION.to_string(), 1)]);
    assert_eq!(admitted_delta, [(ADMISSION.to_string(), 1)]);
    assert_eq!(expected, [(ADMISSION.to_string(), 1)]);
    assert_eq!(attested, [(BROKER.to_string(), 1)]);
}

/// A candidate is bound to the name it priced: `Expected` holds that name in a private field, so an `Admitted` or an
/// `AdmittedDelta` built from it carries the name, and the entry path refuses a candidate of another name.
#[test]
fn test_an_admission_is_bound_to_the_name_it_priced() {
    let admission = source(ADMISSION);
    let fields: Vec<(String, String, bool)> = admission
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Struct(item) if item.ident == "Expected" => Some(item),
            _ => None,
        })
        .expect("admission.rs declares `Expected`")
        .fields
        .iter()
        .map(|field| {
            (
                field
                    .ident
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default(),
                type_names(&field.ty),
                matches!(field.vis, syn::Visibility::Inherited),
            )
        })
        .collect();
    assert_eq!(
        fields.first(),
        Some(&("symbol".to_string(), "Symbol".to_string(), true))
    );
    assert!(fields.iter().all(|(_, _, private)| *private), "{fields:?}");
    let strategy = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/common/strategy.rs"),
    )
    .unwrap();
    let top_up = syn::parse_file(&strategy)
        .unwrap()
        .items
        .into_iter()
        .filter_map(|item| match item {
            syn::Item::Impl(item) if type_names(&item.self_ty) == "Decided" => Some(item),
            _ => None,
        })
        .flat_map(|item| item.items)
        .find_map(|item| match item {
            syn::ImplItem::Fn(function) if function.sig.ident == "top_up" => Some(function),
            _ => None,
        })
        .expect("strategy.rs declares `Decided::top_up`");
    let mut refusals = Refusals::default();
    refusals.visit_impl_item_fn(&top_up);
    assert_eq!(refusals.other_symbol, 1);
}

/// Every path naming `OtherSymbol`, the refusal of an admission entered under another name.
#[derive(Default)]
struct Refusals {
    other_symbol: usize,
}

impl<'ast> Visit<'ast> for Refusals {
    fn visit_path(&mut self, path: &'ast syn::Path) {
        if path
            .segments
            .last()
            .is_some_and(|segment| segment.ident == "OtherSymbol")
        {
            self.other_symbol += 1;
        }
        visit::visit_path(self, path);
    }
}

#[test]
fn test_admitted_and_paper_hold_only_private_fields() {
    let private = |file: &syn::File, name: &str| {
        file.items.iter().any(|item| match item {
            syn::Item::Struct(item) if item.ident == name => item
                .fields
                .iter()
                .all(|field| matches!(field.vis, syn::Visibility::Inherited)),
            _ => false,
        })
    };
    assert!(private(&source(ADMISSION), "Admitted"));
    assert!(private(&source(ADMISSION), "AdmittedDelta"));
    assert!(private(&source("common/strategy.rs"), "Paper"));
}

/// Every want that adds exposure carries the priced candidate the whole delta's admission reads, or the paper
/// attestation; holds and keeps carry only their holding or live field, which license nothing.
#[test]
fn test_every_want_that_adds_exposure_carries_its_licence() {
    let strategy = source("common/strategy.rs");
    let want = strategy
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Enum(item) if item.ident == "Want" => Some(item),
            _ => None,
        })
        .expect("strategy.rs declares `Want`");
    let licences: Vec<(String, Vec<String>)> = want
        .variants
        .iter()
        .map(|variant| {
            (
                variant.ident.to_string(),
                variant
                    .fields
                    .iter()
                    .map(|field| type_names(&field.ty))
                    .collect(),
            )
        })
        .collect();
    assert_eq!(
        licences,
        [
            (
                "Hold".to_string(),
                vec!["Holding".to_string(), "Unscored".to_string()]
            ),
            ("Keep".to_string(), vec!["HeldField".to_string()]),
            (
                "Enter".to_string(),
                vec!["Holding".to_string(), "Expected".to_string()]
            ),
            (
                "Exercise".to_string(),
                vec!["Holding".to_string(), "Paper".to_string()]
            ),
        ]
    );
}

/// The live decide and the session that runs it each take the cost model as an argument.
#[test]
fn test_the_decide_and_the_session_take_the_cost_model() {
    let strategy = source("common/strategy.rs");
    let decide = strategy
        .items
        .iter()
        .find_map(|item| match item {
            syn::Item::Trait(item) if item.ident == "Decide" => Some(item),
            _ => None,
        })
        .expect("strategy.rs declares `Decide`");
    let signatures: Vec<Vec<String>> = decide
        .items
        .iter()
        .filter_map(|item| match item {
            syn::TraitItem::Fn(function) => Some(argument_types(&function.sig)),
            _ => None,
        })
        .collect();
    assert_eq!(
        signatures,
        [
            vec!["Decision".to_string(), "CostModel".to_string()],
            vec!["MarketState".to_string()],
        ]
    );
    let trader = source("trader.rs");
    let new = trader
        .items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Impl(item) if type_names(&item.self_ty) == "Session" => Some(item),
            _ => None,
        })
        .flat_map(|item| &item.items)
        .find_map(|item| match item {
            syn::ImplItem::Fn(function) if function.sig.ident == "new" => Some(&function.sig),
            _ => None,
        })
        .expect("trader.rs declares `Session::new`");
    assert!(
        argument_types(new).contains(&"CostModel".to_string()),
        "{:?}",
        argument_types(new)
    );
}

/// The checks see what they look for: a literal outside the admission, a `Deserialize` derived on a licence and a
/// call of the attestation are counted, and a literal or call inside a test module is not.
#[test]
fn test_the_checks_see_a_builder() {
    let outside = builders(
        "fn f() { let a = Admitted { expected, net }; let d = AdmittedDelta { legs, net, floor }; \
         let e = Expected { symbol }; let p = Paper::attested(); }",
    );
    assert_eq!(
        (
            outside.admitted,
            outside.admitted_delta,
            outside.expected,
            outside.attested
        ),
        (1, 1, 1, 1)
    );
    let derived = builders(
        "#[derive(Debug, serde::Deserialize)] struct AdmittedDelta { legs: u8 } \
         #[derive(Deserialize)] struct Admitted { net: u8 } #[derive(Clone)] struct Expected { symbol: u8 }",
    );
    assert_eq!(
        (derived.admitted, derived.admitted_delta, derived.expected),
        (1, 1, 0)
    );
    assert_eq!(
        builders("fn f() { strategy::Paper(()); Paper(()); Licence::Paper(paper); }").attested,
        2
    );
    let tested = builders(
        "#[cfg(test)] mod tests { fn f() { let a = Admitted { expected, net }; Paper::attested(); } }",
    );
    assert_eq!((tested.admitted, tested.attested), (0, 0));
}
