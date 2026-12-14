//! Hides credential values in SQL text before Beacon stores or logs the text.
//!
//! The query metrics keep the text of each query in the database file. A credential in
//! that text is readable by anyone who can read the file or the metrics table. This
//! module finds the values of credential options and replaces them with [`REDACTED`]:
//!
//! - In the option list of `CREATE [PERSISTENT|TEMPORARY] SECRET`, every value except
//!   the value of `TYPE` and `SCOPE`.
//! - In any other `( key value, … )` list, the value of a key that names a credential,
//!   for example `'token'` in `ATTACH … WITH (…)` or `'aws.secret_access_key'` in
//!   `CREATE EXTERNAL TABLE … OPTIONS (…)`.

use datafusion::sql::sqlparser::{
    dialect::GenericDialect,
    tokenizer::{Location, Token, TokenWithSpan, Tokenizer, Whitespace},
};

/// The text that replaces a credential value.
pub const REDACTED: &str = "'***'";

/// The shortest value that [`RedactedSql::scrub`] removes from a message. A shorter value
/// is so common in a message that its removal makes the message unreadable.
const MIN_SCRUB_LEN: usize = 4;

/// Parts of a credential key, in lowercase. A key that holds one of them names a credential.
const CREDENTIAL_KEY_PARTS: &[&str] = &[
    "secret",
    "password",
    "passwd",
    "token",
    "key_id",
    "access_key",
    "account_key",
    "private_key",
    "api_key",
    "sas_key",
    "credential",
];

/// The SQL text without its credential values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedactedSql {
    /// The SQL text with each credential value replaced by [`REDACTED`].
    pub sql: String,
    /// The credential values that the text held, without their quotes.
    pub values: Vec<String>,
}

impl RedactedSql {
    /// `true` when the text held no credential value.
    pub fn is_unchanged(&self) -> bool {
        self.values.is_empty()
    }

    /// The message with each credential value of the text replaced by `***`.
    ///
    /// A parser error can quote the token where the parse stopped. That token can be a
    /// credential value. Values shorter than 4 characters stay in the message.
    pub fn scrub(&self, message: &str) -> String {
        let mut message = message.to_string();
        for value in &self.values {
            if value.chars().count() >= MIN_SCRUB_LEN {
                message = message.replace(value.as_str(), "***");
            }
        }
        message
    }
}

/// Replaces the credential values of `sql` with [`REDACTED`].
///
/// Text that does not tokenize comes back unchanged: it does not parse, so no statement
/// runs and the query metrics do not keep it.
pub fn redact_credentials(sql: &str) -> RedactedSql {
    let unchanged = || RedactedSql {
        sql: sql.to_string(),
        values: Vec::new(),
    };
    let Ok(tokens) = Tokenizer::new(&GenericDialect {}, sql)
        .with_unescape(false)
        .tokenize_with_location()
    else {
        return unchanged();
    };

    let redact = credential_tokens(&tokens);
    if redact.is_empty() {
        return unchanged();
    }

    let offsets = LineOffsets::new(sql);
    let mut ranges = Vec::with_capacity(redact.len());
    for &index in &redact {
        let span = tokens[index].span;
        match (offsets.byte(sql, span.start), offsets.byte(sql, span.end)) {
            (Some(start), Some(end)) if start < end => ranges.push((start, end)),
            // A span outside the text means the tokens do not map onto it. Keep nothing.
            _ => {
                return RedactedSql {
                    sql: REDACTED.to_string(),
                    values: redact
                        .iter()
                        .map(|&i| token_value(&tokens[i].token))
                        .collect(),
                }
            }
        }
    }

    let mut redacted = String::with_capacity(sql.len());
    let mut position = 0;
    for &(start, end) in &ranges {
        redacted.push_str(&sql[position..start]);
        redacted.push_str(REDACTED);
        position = end;
    }
    redacted.push_str(&sql[position..]);

    RedactedSql {
        sql: redacted,
        values: redact
            .iter()
            .map(|&i| token_value(&tokens[i].token))
            .collect(),
    }
}

/// One `( … )` list that the scan is in.
struct List {
    /// The option list of a `CREATE SECRET` statement.
    secret: bool,
    /// The indexes of the tokens of the current entry, without whitespace.
    entry: Vec<usize>,
}

/// The indexes of the credential value tokens, in text order.
fn credential_tokens(tokens: &[TokenWithSpan]) -> Vec<usize> {
    let mut redact = Vec::new();
    let mut lists: Vec<List> = Vec::new();
    // The tokens of the current statement outside every list, without whitespace.
    let mut head: Vec<&Token> = Vec::new();
    let mut secret_list_seen = false;

    for (index, token) in tokens.iter().enumerate() {
        match &token.token {
            Token::Whitespace(_) => {}
            Token::LParen => {
                if let Some(parent) = lists.last_mut() {
                    parent.entry.push(index);
                }
                let secret = lists.is_empty() && !secret_list_seen && is_create_secret(&head);
                secret_list_seen |= secret;
                lists.push(List {
                    secret,
                    entry: Vec::new(),
                });
            }
            Token::RParen => {
                if let Some(list) = lists.pop() {
                    finish_entry(tokens, &list, &mut redact);
                }
                if let Some(parent) = lists.last_mut() {
                    parent.entry.push(index);
                }
            }
            Token::Comma => {
                if let Some(list) = lists.last_mut() {
                    finish_entry(tokens, list, &mut redact);
                    list.entry.clear();
                }
            }
            Token::SemiColon if lists.is_empty() => {
                head.clear();
                secret_list_seen = false;
            }
            other => match lists.last_mut() {
                Some(list) => list.entry.push(index),
                None => head.push(other),
            },
        }
    }
    // An unclosed list still holds values.
    while let Some(list) = lists.pop() {
        finish_entry(tokens, &list, &mut redact);
    }

    redact.sort_unstable();
    redact.dedup();
    redact
}

/// Whether the statement head is `CREATE [PERSISTENT|TEMPORARY] SECRET`, as the parser
/// detects it.
fn is_create_secret(head: &[&Token]) -> bool {
    let word = |index: usize| match head.get(index) {
        Some(Token::Word(word)) => word.value.to_ascii_uppercase(),
        _ => String::new(),
    };
    word(0) == "CREATE"
        && (word(1) == "SECRET"
            || (matches!(word(1).as_str(), "PERSISTENT" | "TEMPORARY") && word(2) == "SECRET"))
}

/// Adds the credential value tokens of the current entry of `list` to `redact`.
fn finish_entry(tokens: &[TokenWithSpan], list: &List, redact: &mut Vec<usize>) {
    let entry: Vec<usize> = list
        .entry
        .iter()
        .copied()
        .filter(|&index| tokens[index].token != Token::Eq)
        .collect();
    let Some((&key, values)) = entry.split_first() else {
        return;
    };
    if values.is_empty() {
        return;
    }

    if list.secret {
        // Every value is a credential, except the first value of TYPE and SCOPE.
        let key = token_value(&tokens[key].token).to_ascii_uppercase();
        let skip = usize::from(key == "TYPE" || key == "SCOPE");
        redact.extend(
            values
                .iter()
                .skip(skip)
                .filter(|&&i| is_value(&tokens[i].token)),
        );
        return;
    }

    // `key value`: the key is all tokens but the last, for a dotted key such as `aws.secret`.
    let (&value, key_tokens) = entry
        .split_last()
        .expect("the entry has two tokens or more");
    if !is_value(&tokens[value].token) {
        return;
    }
    let mut key = String::new();
    for &index in key_tokens {
        match &tokens[index].token {
            Token::Period => key.push('.'),
            token @ (Token::Word(_)
            | Token::SingleQuotedString(_)
            | Token::DoubleQuotedString(_)) => key.push_str(&token_value(token)),
            _ => return,
        }
    }
    let key = key.to_ascii_lowercase();
    if CREDENTIAL_KEY_PARTS.iter().any(|part| key.contains(part)) {
        redact.push(value);
    }
}

/// Whether `token` can be an option value.
fn is_value(token: &Token) -> bool {
    matches!(
        token,
        Token::Word(_)
            | Token::Number(_, _)
            | Token::SingleQuotedString(_)
            | Token::DoubleQuotedString(_)
            | Token::TripleSingleQuotedString(_)
            | Token::TripleDoubleQuotedString(_)
            | Token::DollarQuotedString(_)
            | Token::SingleQuotedByteStringLiteral(_)
            | Token::DoubleQuotedByteStringLiteral(_)
            | Token::NationalStringLiteral(_)
            | Token::EscapedStringLiteral(_)
            | Token::UnicodeStringLiteral(_)
            | Token::HexStringLiteral(_)
    )
}

/// The text of `token` without its quotes.
fn token_value(token: &Token) -> String {
    match token {
        Token::Word(word) => word.value.clone(),
        Token::Number(number, _) => number.clone(),
        Token::SingleQuotedString(s)
        | Token::DoubleQuotedString(s)
        | Token::TripleSingleQuotedString(s)
        | Token::TripleDoubleQuotedString(s)
        | Token::SingleQuotedByteStringLiteral(s)
        | Token::DoubleQuotedByteStringLiteral(s)
        | Token::NationalStringLiteral(s)
        | Token::EscapedStringLiteral(s)
        | Token::UnicodeStringLiteral(s)
        | Token::HexStringLiteral(s) => s.clone(),
        Token::DollarQuotedString(s) => s.value.clone(),
        Token::Whitespace(Whitespace::Space) => " ".to_string(),
        other => other.to_string(),
    }
}

/// The byte offset of each line start, for the conversion of a tokenizer location.
struct LineOffsets(Vec<usize>);

impl LineOffsets {
    fn new(text: &str) -> Self {
        let mut starts = vec![0];
        starts.extend(text.match_indices('\n').map(|(index, _)| index + 1));
        Self(starts)
    }

    /// The byte offset of `location`. The tokenizer counts lines and columns from 1, and
    /// columns in characters.
    fn byte(&self, text: &str, location: Location) -> Option<usize> {
        let line_start = *self.0.get((location.line as usize).checked_sub(1)?)?;
        let column = (location.column as usize).checked_sub(1)?;
        let line = &text[line_start..];
        let offset = match line.char_indices().nth(column) {
            Some((offset, _)) => offset,
            // The location just after the last character of the text.
            None if line.chars().count() == column => line.len(),
            None => return None,
        };
        Some(line_start + offset)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_secret_keeps_type_and_scope_only() {
        let redacted = redact_credentials(
            "CREATE PERSISTENT SECRET p (TYPE S3, KEY_ID 'AKIA', SECRET 'topsecret', REGION 'eu-west-1', SCOPE 's3://b')",
        );
        assert_eq!(
            redacted.sql,
            "CREATE PERSISTENT SECRET p (TYPE S3, KEY_ID '***', SECRET '***', REGION '***', SCOPE 's3://b')"
        );
        assert_eq!(redacted.values, ["AKIA", "topsecret", "eu-west-1"]);
    }

    #[test]
    fn create_secret_in_lowercase_with_bare_words_and_newlines() {
        let redacted = redact_credentials(
            "create secret b (\n  type beacon,\n  token abc123,\n  scope 'http://x'\n)",
        );
        assert_eq!(
            redacted.sql,
            "create secret b (\n  type beacon,\n  token '***',\n  scope 'http://x'\n)"
        );
    }

    #[test]
    fn malformed_create_secret_hides_every_value() {
        let redacted = redact_credentials(
            "CREATE SECRET p (TYPE S3, KEY_ID 'AKIA' 'topsecret', SCOPE 's3://b')",
        );
        assert_eq!(
            redacted.sql,
            "CREATE SECRET p (TYPE S3, KEY_ID '***' '***', SCOPE 's3://b')"
        );
        let message = "Expected: ), found: 'topsecret' at Line: 1, Column: 41";
        assert_eq!(
            redacted.scrub(message),
            "Expected: ), found: '***' at Line: 1, Column: 41"
        );
    }

    #[test]
    fn unclosed_create_secret_hides_its_values() {
        let redacted = redact_credentials("CREATE SECRET p (TYPE S3, SECRET 'topsecret'");
        assert_eq!(redacted.sql, "CREATE SECRET p (TYPE S3, SECRET '***'");
    }

    #[test]
    fn secret_name_and_quoted_text_survive() {
        let sql = "CREATE SECRET 'name' (TYPE S3, SECRET 'it''s', SCOPE 's3://ü/b')";
        let redacted = redact_credentials(sql);
        assert_eq!(
            redacted.sql,
            "CREATE SECRET 'name' (TYPE S3, SECRET '***', SCOPE 's3://ü/b')"
        );
    }

    #[test]
    fn attach_token_and_password_are_hidden() {
        let redacted = redact_credentials(
            "ATTACH 'grpc://h:5001' AS r WITH ('token' 'abc', 'username' 'u', 'password' = 'p', 'tls' 'true')",
        );
        assert_eq!(
            redacted.sql,
            "ATTACH 'grpc://h:5001' AS r WITH ('token' '***', 'username' 'u', 'password' = '***', 'tls' 'true')"
        );
    }

    #[test]
    fn external_table_credential_options_are_hidden() {
        let redacted = redact_credentials(
            "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION 's3://b/' \
             OPTIONS (aws.access_key_id 'AKIA', 'aws.secret_access_key' 'shh', aws.region 'eu')",
        );
        assert_eq!(
            redacted.sql,
            "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION 's3://b/' \
             OPTIONS (aws.access_key_id '***', 'aws.secret_access_key' '***', aws.region 'eu')"
        );
    }

    #[test]
    fn plain_queries_are_unchanged() {
        for sql in [
            "SELECT token, secret FROM t WHERE password = 'x' AND f(secret, 'y')",
            "SELECT 'unterminated",
            "",
            "CREATE TABLE secret (a INT, b VARCHAR)",
        ] {
            let redacted = redact_credentials(sql);
            assert_eq!(redacted.sql, sql);
            assert!(redacted.is_unchanged(), "{sql}");
        }
    }

    #[test]
    fn a_second_statement_is_checked_on_its_own() {
        let redacted =
            redact_credentials("SELECT 1; CREATE SECRET p (TYPE S3, SECRET 'topsecret')");
        assert_eq!(
            redacted.sql,
            "SELECT 1; CREATE SECRET p (TYPE S3, SECRET '***')"
        );
    }
}
