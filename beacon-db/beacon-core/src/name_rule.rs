//! The names a new table, view or function can have.
//!
//! Beacon puts names into object-store paths and `db://` URIs. A space or `é` is
//! percent-encoded there, `#` and `?` start a URI fragment or query, `/` adds a
//! folder, and `.` splits a qualified name. So a new name holds only ASCII
//! letters, digits, `_` and `-`. Names that exist already stay usable.
//!
//! A table has the folder `db://<name>/`, and `DROP TABLE` deletes that folder.
//! Beacon keeps folders of its own in the same store, so a new name must not be
//! the name of such a folder.

use beacon_datafusion_ext::table_ext::MATERIALIZED_VIEW_PREFIX;

/// The `db://` folder that holds one `<name>.json` per SQL function.
pub(crate) const FUNCTIONS_PREFIX: &str = "__functions";

/// The `db://` folder that holds one `<name>.json` per crawler.
pub(crate) const CRAWLERS_PREFIX: &str = "__crawlers__";

/// The `db://` folder that holds one `<name>.json` per persistent secret.
pub(crate) const SECRETS_PREFIX: &str = "__beacon_secrets__";

/// Each `db://` folder that is not a table folder.
const RESERVED_FOLDERS: [&str; 4] = [
    FUNCTIONS_PREFIX,
    CRAWLERS_PREFIX,
    SECRETS_PREFIX,
    MATERIALIZED_VIEW_PREFIX,
];

/// Refuse `name` for a new object of `kind` when it is the name of a folder that
/// Beacon keeps in the `db://` store.
pub(crate) fn check_not_reserved(kind: &str, name: &str) -> anyhow::Result<()> {
    for folder in RESERVED_FOLDERS {
        // A store on a Windows or macOS disk does not tell `A` from `a`.
        anyhow::ensure!(
            !name.eq_ignore_ascii_case(folder),
            "{kind} name '{name}' is reserved; choose another name"
        );
    }
    Ok(())
}

/// Refuse `name` for a new object of `kind` (`"Table"`, `"View"`, ...) when it
/// holds a character outside the allowed set or is a reserved name.
pub(crate) fn check_new_name(kind: &str, name: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'),
        "{kind} name '{name}' is not valid: use only letters, digits, '_' and '-'"
    );
    check_not_reserved(kind, name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_letters_digits_underscore_and_hyphen() {
        for name in [
            "obs",
            "MyTable",
            "ocean_profiles",
            "argo-2024",
            "2024",
            "_x",
        ] {
            assert!(check_new_name("Table", name).is_ok(), "{name}");
        }
    }

    #[test]
    fn refuses_characters_that_change_a_path_or_uri() {
        for name in [
            "", "odd name", "x#a", "x?a", "x/a", "x\\a", "x.a", "x%20a", "café",
        ] {
            let error = check_new_name("Table", name).expect_err(name).to_string();
            assert!(error.contains("Table name"), "{error}");
        }
    }

    #[test]
    fn refuses_the_folders_of_beacon_in_the_db_store() {
        for name in [
            "__functions",
            "__crawlers__",
            "__beacon_secrets__",
            "__materialized__",
            "__Functions",
        ] {
            let error = check_new_name("Table", name).expect_err(name).to_string();
            assert!(error.contains("is reserved"), "{error}");
        }
    }

    #[test]
    fn accepts_a_name_that_only_starts_with_a_reserved_name() {
        for name in ["__functions_2024", "functions", "__crawlers"] {
            assert!(check_new_name("Table", name).is_ok(), "{name}");
        }
    }
}
