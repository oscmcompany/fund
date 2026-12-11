//! Each profile bucket is named from the profile itself, hyphens only, so no profile writes another's.

/// Every `[profiles.<name>]` section with its profile bucket default, if it has one.
fn profile_buckets(manifest: &str) -> Vec<(String, Option<String>)> {
    let mut sections: Vec<(String, Option<String>)> = Vec::new();
    for line in manifest.lines() {
        if let Some(profile) = line
            .strip_prefix("[profiles.")
            .and_then(|rest| rest.strip_suffix(']'))
        {
            sections.push((profile.trim_matches('"').to_string(), None));
        } else if line.starts_with("AWS_S3_PROFILE_BUCKET_NAME") {
            let (_, bucket) = sections.last_mut().expect("a key sits inside a profile");
            *bucket = line
                .split("default = \"")
                .nth(1)
                .and_then(|rest| rest.split('"').next())
                .map(str::to_string);
        }
    }
    sections
}

#[test]
fn test_each_profile_names_its_own_profile_bucket() {
    let manifest = std::fs::read_to_string("secretspec.toml").unwrap();
    let buckets = profile_buckets(&manifest);
    assert!(!buckets.is_empty(), "no profiles read");
    for (profile, bucket) in buckets {
        let expected = match profile.as_str() {
            // Credential-less, so it has no bucket of its own to write.
            "development" => None,
            _ => Some(format!("oscm-fund-{}", profile.replace(['/', '.'], "-"))),
        };
        assert_eq!(bucket, expected, "{profile}");
    }
}

#[test]
fn test_the_named_profiles_read_their_literal_buckets() {
    let manifest = std::fs::read_to_string("secretspec.toml").unwrap();
    let buckets = profile_buckets(&manifest);
    let find = |profile: &str| {
        buckets
            .iter()
            .find(|(name, _)| name == profile)
            .and_then(|(_, bucket)| bucket.clone())
    };
    assert_eq!(find("production").as_deref(), Some("oscm-fund-production"));
    assert_eq!(
        find("development/john.forstmeier").as_deref(),
        Some("oscm-fund-development-john-forstmeier")
    );
}

const REQUIRED: [&str; 9] = [
    "FUND_UNIVERSE",
    "FUND_GROSS_LIMIT",
    "FUND_PER_NAME_LIMIT",
    "FUND_DAILY_LOSS_LIMIT",
    "FUND_PER_NAME_LOSS_LIMIT",
    "FUND_FLAT_BEFORE_CLOSE_MINUTES",
    "FUND_MARKET_UNIVERSE_SIZE",
    "FUND_HALT_RULE",
    "FUND_TRADING_ACCOUNT",
];

/// Each way `manifest` breaks the rule for `required`: a name no profile declares, or a declaring line with a default.
fn required_breaches(manifest: &str, required: &[&str]) -> Vec<String> {
    let mut breaches = Vec::new();
    for name in required {
        let prefix = format!("{name} ");
        let declaring: Vec<&str> = manifest
            .lines()
            .filter(|line| line.starts_with(&prefix))
            .collect();
        if declaring.is_empty() {
            breaches.push(format!("{name} is declared by no profile"));
        }
        for line in declaring {
            if line.contains("default =") {
                breaches.push(line.to_string());
            }
        }
    }
    breaches
}

/// The trader's required parameters carry no default in any profile, so a profile that forgot one refuses the start
/// rather than trading a value nobody chose.
#[test]
fn test_the_traders_required_parameters_have_no_default() {
    let manifest = std::fs::read_to_string("secretspec.toml").unwrap();
    assert_eq!(
        required_breaches(&manifest, &REQUIRED),
        Vec::<String>::new()
    );
}

/// A parameter declared in two profiles without a default keeps the rule, one declared with a default or by no profile
/// breaks it.
#[test]
fn test_a_required_parameter_is_judged_per_declaring_line() {
    let both = "[profiles.production]\nFUND_UNIVERSE = { required = true }\n\
                [profiles.development]\nFUND_UNIVERSE = { required = true }\n";
    assert_eq!(
        required_breaches(both, &["FUND_UNIVERSE"]),
        Vec::<String>::new()
    );
    let defaulted = "FUND_UNIVERSE = { required = true, default = \"SPY\" }\n";
    assert_eq!(
        required_breaches(defaulted, &["FUND_UNIVERSE"]),
        ["FUND_UNIVERSE = { required = true, default = \"SPY\" }"]
    );
    assert_eq!(
        required_breaches("", &["FUND_UNIVERSE"]),
        ["FUND_UNIVERSE is declared by no profile"]
    );
}

/// Every `[profiles.<name>]` section with its declaring lines.
fn profiles(manifest: &str) -> Vec<(String, Vec<&str>)> {
    let mut sections: Vec<(String, Vec<&str>)> = Vec::new();
    for line in manifest.lines() {
        if let Some(profile) = line
            .strip_prefix("[profiles.")
            .and_then(|rest| rest.strip_suffix(']'))
        {
            sections.push((profile.trim_matches('"').to_string(), Vec::new()));
        } else if let Some((_, lines)) = sections.last_mut()
            && line.contains(" = {")
        {
            lines.push(line);
        }
    }
    sections
}

/// The trader's account is stated once, by `FUND_TRADING_ACCOUNT`, and its keys are required with no default in each
/// profile that states it, so no profile trades on keys nobody set.
#[test]
fn test_each_trading_profile_requires_its_alpaca_keys() {
    let manifest = std::fs::read_to_string("secretspec.toml").unwrap();
    let trading: Vec<String> = profiles(&manifest)
        .into_iter()
        .filter(|(_, lines)| {
            lines
                .iter()
                .any(|line| line.starts_with("FUND_TRADING_ACCOUNT "))
        })
        .flat_map(|(profile, lines)| {
            ["ALPACA_API_KEY_ID", "ALPACA_API_SECRET"]
                .into_iter()
                .filter(move |key| {
                    let prefix = format!("{key} ");
                    !lines.iter().any(|line| {
                        line.starts_with(&prefix)
                            && line.contains("required = true")
                            && !line.contains("default =")
                    })
                })
                .map(move |key| format!("{profile} {key}"))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(trading, Vec::<String>::new());
    let stating: Vec<String> = profiles(&manifest)
        .into_iter()
        .filter(|(_, lines)| {
            lines
                .iter()
                .any(|line| line.starts_with("FUND_TRADING_ACCOUNT "))
        })
        .map(|(profile, _)| profile)
        .collect();
    assert_eq!(stating, ["production", "development/john.forstmeier"]);
}
