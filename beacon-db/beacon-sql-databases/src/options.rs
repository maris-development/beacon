//! Translation of Beacon's user-facing connection options into the parameter
//! maps expected by `datafusion-table-providers` connection pools.
//!
//! Beacon exposes a small, engine-neutral set of `OPTIONS` keys
//! (`host`, `port`, `user`, `database`, `sslmode`, …) in the `CREATE EXTERNAL
//! TABLE` DDL. The password is handled separately (encrypted), so it is never
//! part of the persisted `options` map. This module maps the neutral keys to
//! each engine's pool keys (e.g. MySQL wants `tcp_port`, both want `db`/`pass`).

use std::collections::{BTreeMap, HashMap};

use datafusion_table_providers::util::secrets::to_secret_map;
use secrecy::SecretString;

use crate::SqlEngine;

/// Build the engine-specific connection-pool parameter map from beacon's
/// neutral `options` plus the decrypted `password` (if any).
pub(crate) fn build_pool_params(
    engine: SqlEngine,
    options: &BTreeMap<String, String>,
    password: Option<SecretString>,
) -> HashMap<String, SecretString> {
    // ODBC is configured by a single connection string, not pooled host/port keys, so it takes a
    // different assembly path.
    #[cfg(feature = "odbc")]
    if engine == SqlEngine::Odbc {
        return build_odbc_params(options, password);
    }

    let mut params: HashMap<String, String> = HashMap::with_capacity(options.len() + 1);
    for (key, value) in options {
        let mapped = match key.as_str() {
            // Both pools use `db` for the database name.
            "database" | "dbname" => "db",
            // Postgres uses `port`; MySQL uses `tcp_port`.
            "port" => engine.port_key(),
            other => other,
        };
        params.insert(mapped.to_string(), value.clone());
    }

    let mut secret_params = to_secret_map(params);
    if let Some(password) = password {
        // Both pools read the password from `pass`.
        secret_params.insert("pass".to_string(), password);
    }
    secret_params
}

/// Build the ODBC pool's single `connection_string` parameter from beacon's options.
///
/// Two ways to configure it:
/// - a raw `connection_string` option, passed through verbatim (full control); or
/// - individual options joined as ODBC `Key=Value;` pairs — the user supplies ODBC key names
///   (`Driver`, `Server`, `Database`, `UID`, …), since connection-string keys are driver-specific
///   and beacon does not invent an abstraction over them.
///
/// The password is stored encrypted (never in `options`) and injected here as `PWD`, unless the
/// connection string already carries one.
#[cfg(feature = "odbc")]
fn build_odbc_params(
    options: &BTreeMap<String, String>,
    password: Option<SecretString>,
) -> HashMap<String, SecretString> {
    use secrecy::ExposeSecret as _;

    let mut connection_string = match options.get("connection_string") {
        Some(raw) => raw.clone(),
        None => {
            let mut pairs = Vec::with_capacity(options.len());
            for (key, value) in options {
                pairs.push(format!("{key}={}", odbc_value(value)));
            }
            pairs.join(";")
        }
    };

    if let Some(password) = password {
        if !odbc_has_password(&connection_string) {
            if !connection_string.is_empty() && !connection_string.ends_with(';') {
                connection_string.push(';');
            }
            connection_string.push_str("PWD=");
            connection_string.push_str(&odbc_value(password.expose_secret()));
        }
    }

    let mut params = HashMap::new();
    params.insert(
        "connection_string".to_string(),
        SecretString::from(connection_string),
    );
    params
}

/// An ODBC connection-string value, in braces when it has `;`, `{`, `}` or
/// outer spaces. A `}` inside braces is written as `}}`.
///
/// A value already in one pair of braces, such as `{ODBC Driver 18}`, stays
/// as it is.
#[cfg_attr(not(feature = "odbc"), allow(dead_code))]
fn odbc_value(value: &str) -> std::borrow::Cow<'_, str> {
    if odbc_is_braced(value) {
        return std::borrow::Cow::Borrowed(value);
    }
    let needs_braces = value.contains([';', '{', '}']) || value.trim() != value;
    if !needs_braces {
        return std::borrow::Cow::Borrowed(value);
    }
    std::borrow::Cow::Owned(format!("{{{}}}", value.replace('}', "}}")))
}

/// Whether `value` is one complete braced value: `{` at the start, and the
/// first `}` that is not doubled at the end.
#[cfg_attr(not(feature = "odbc"), allow(dead_code))]
fn odbc_is_braced(value: &str) -> bool {
    let Some(inner) = value.strip_prefix('{') else {
        return false;
    };
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '}' {
            continue;
        }
        if chars.peek() == Some(&'}') {
            chars.next();
            continue;
        }
        return chars.peek().is_none();
    }
    false
}

/// Whether a connection string has a `PWD` or `Password` key.
///
/// The parse follows the ODBC rules, so a `pwd=` inside a braced value does
/// not count.
#[cfg_attr(not(feature = "odbc"), allow(dead_code))]
fn odbc_has_password(connection_string: &str) -> bool {
    let mut chars = connection_string.chars().peekable();
    loop {
        let mut key = String::new();
        let mut found_equals = false;
        while let Some(c) = chars.next() {
            if c == '=' {
                found_equals = true;
                break;
            }
            if c == ';' {
                break;
            }
            key.push(c);
        }
        let key = key.trim();
        if found_equals && (key.eq_ignore_ascii_case("pwd") || key.eq_ignore_ascii_case("password"))
        {
            return true;
        }
        if found_equals {
            skip_odbc_value(&mut chars);
        }
        if chars.peek().is_none() {
            return false;
        }
    }
}

/// Move `chars` past one value and its `;`.
#[cfg_attr(not(feature = "odbc"), allow(dead_code))]
fn skip_odbc_value(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) {
    while chars.peek() == Some(&' ') {
        chars.next();
    }
    if chars.peek() == Some(&'{') {
        chars.next();
        while let Some(c) = chars.next() {
            if c == '}' {
                if chars.peek() == Some(&'}') {
                    chars.next();
                    continue;
                }
                break;
            }
        }
    }
    for c in chars.by_ref() {
        if c == ';' {
            break;
        }
    }
}

#[cfg(test)]
mod odbc_escape_tests {
    use super::*;

    #[test]
    fn a_value_with_a_separator_goes_in_braces() {
        assert_eq!(odbc_value("plain"), "plain");
        assert_eq!(odbc_value("a;UID=admin"), "{a;UID=admin}");
        assert_eq!(odbc_value("x}y"), "{x}}y}");
        assert_eq!(odbc_value(" pad"), "{ pad}");
        assert_eq!(
            odbc_value("{ODBC Driver 18 for SQL Server}"),
            "{ODBC Driver 18 for SQL Server}"
        );
        // Not one braced value, so it is escaped as a whole.
        assert_eq!(odbc_value("{a}b}"), "{{a}}b}}}");
    }

    #[test]
    fn only_a_pwd_key_counts_as_a_password() {
        assert!(odbc_has_password("Server=h;PWD=inline"));
        assert!(odbc_has_password("Server=h; password = x"));
        assert!(odbc_has_password("Driver={x;pwd=y};Pwd={a;b}"));
        assert!(!odbc_has_password("Driver={x;pwd=y};Server=h"));
        assert!(!odbc_has_password("Server=h;Database=mypwd=db"));
        assert!(!odbc_has_password(""));
    }
}

#[cfg(all(test, feature = "odbc"))]
mod odbc_tests {
    use super::*;
    use secrecy::ExposeSecret as _;

    #[test]
    fn assembles_a_connection_string_from_options_and_injects_the_password() {
        let mut opts = BTreeMap::new();
        opts.insert(
            "Driver".to_string(),
            "{ODBC Driver 18 for SQL Server}".to_string(),
        );
        opts.insert("Server".to_string(), "sql.internal,1433".to_string());
        opts.insert("Database".to_string(), "sales".to_string());
        opts.insert("UID".to_string(), "reader".to_string());

        let params = build_odbc_params(&opts, Some(SecretString::from("s3cret".to_string())));
        let cs = params["connection_string"].expose_secret();
        // BTreeMap orders keys, so this is deterministic.
        assert!(cs.contains("Driver={ODBC Driver 18 for SQL Server}"));
        assert!(cs.contains("Server=sql.internal,1433"));
        assert!(cs.contains("Database=sales"));
        assert!(cs.contains("UID=reader"));
        assert!(cs.ends_with("PWD=s3cret"));
    }

    #[test]
    fn a_password_with_a_separator_cannot_add_attributes() {
        let mut opts = BTreeMap::new();
        opts.insert("Server".to_string(), "h".to_string());
        let params = build_odbc_params(&opts, Some(SecretString::from("a;UID=admin".to_string())));
        assert_eq!(
            params["connection_string"].expose_secret(),
            "Server=h;PWD={a;UID=admin}"
        );
    }

    #[test]
    fn a_raw_connection_string_is_passed_through() {
        let mut opts = BTreeMap::new();
        opts.insert(
            "connection_string".to_string(),
            "Driver={x};Server=h;Database=d".to_string(),
        );
        let params = build_odbc_params(&opts, None);
        assert_eq!(
            params["connection_string"].expose_secret(),
            "Driver={x};Server=h;Database=d"
        );
    }

    #[test]
    fn an_existing_pwd_is_not_duplicated() {
        let mut opts = BTreeMap::new();
        opts.insert(
            "connection_string".to_string(),
            "Server=h;PWD=inline".to_string(),
        );
        let params = build_odbc_params(&opts, Some(SecretString::from("other".to_string())));
        // The connection string already has a password, so the secret is not appended.
        assert_eq!(
            params["connection_string"].expose_secret(),
            "Server=h;PWD=inline"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use secrecy::ExposeSecret as _;

    #[cfg(feature = "mysql")]
    #[test]
    fn maps_neutral_keys_to_mysql_pool_keys() {
        let mut opts = BTreeMap::new();
        opts.insert("host".to_string(), "db.internal".to_string());
        opts.insert("port".to_string(), "3306".to_string());
        opts.insert("database".to_string(), "shop".to_string());
        let params = build_pool_params(
            SqlEngine::MySql,
            &opts,
            Some(SecretString::from("pw".to_string())),
        );
        assert!(params.contains_key("tcp_port"));
        assert!(!params.contains_key("port"));
        assert_eq!(params["db"].expose_secret(), "shop");
        assert_eq!(params["pass"].expose_secret(), "pw");
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn keeps_port_for_postgres() {
        let mut opts = BTreeMap::new();
        opts.insert("port".to_string(), "5432".to_string());
        let params = build_pool_params(SqlEngine::Postgres, &opts, None);
        assert!(params.contains_key("port"));
        assert!(!params.contains_key("pass"));
    }

    /// `dbname` is the libpq spelling; both it and `database` must land on the
    /// pools' `db` key.
    #[test]
    fn dbname_is_an_alias_for_database() {
        let mut opts = BTreeMap::new();
        opts.insert("dbname".to_string(), "shop".to_string());
        let params = build_pool_params(crate::source::tests::engine(), &opts, None);
        assert_eq!(params["db"].expose_secret(), "shop");
        assert!(!params.contains_key("dbname"));
    }

    /// Keys beacon does not translate are handed to the pool verbatim, so new
    /// engine options work without a code change here.
    #[test]
    fn unknown_keys_pass_through_unchanged() {
        let mut opts = BTreeMap::new();
        opts.insert("sslmode".to_string(), "require".to_string());
        opts.insert("user".to_string(), "beacon".to_string());
        let params = build_pool_params(crate::source::tests::engine(), &opts, None);
        assert_eq!(params["sslmode"].expose_secret(), "require");
        assert_eq!(params["user"].expose_secret(), "beacon");
    }

    /// The password is never carried in `options` (it is stored encrypted and
    /// injected here), so a stray `pass` option must not survive as the password.
    #[test]
    fn the_supplied_password_wins_over_an_options_entry() {
        let mut opts = BTreeMap::new();
        opts.insert("pass".to_string(), "stale".to_string());
        let params = build_pool_params(
            crate::source::tests::engine(),
            &opts,
            Some(SecretString::from("fresh".to_string())),
        );
        assert_eq!(params["pass"].expose_secret(), "fresh");
    }

    /// Empty options with no password produce an empty parameter map rather than
    /// injected defaults.
    #[test]
    fn empty_options_produce_no_params() {
        let params = build_pool_params(crate::source::tests::engine(), &BTreeMap::new(), None);
        assert!(params.is_empty());
    }
}
