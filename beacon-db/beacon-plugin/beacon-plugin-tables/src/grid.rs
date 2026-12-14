//! Reads the grid mode of an nd plugin table from its table options.

use std::collections::HashMap;

use beacon_datafusion_ext::nd::GridMode;

const SKIP: &str = "skip_unbroadcastable";
const INFERRED: &str = "skip_inferred_unbroadcastable";
const DIMENSIONS: &str = "read_dimensions";

/// The value of option `key`, or of `format.<key>`: DataFusion prefixes a key without a `.`.
fn option<'a>(options: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    options
        .get(key)
        .or_else(|| options.get(&format!("format.{key}")))
        .map(String::as_str)
}

/// The value of the bool option `key`. No option is `false`.
fn bool_option(options: &HashMap<String, String>, key: &str) -> Result<bool, String> {
    match option(options, key) {
        None => Ok(false),
        Some(value) if value.eq_ignore_ascii_case("true") => Ok(true),
        Some(value) if value.eq_ignore_ascii_case("false") => Ok(false),
        Some(value) => Err(format!(
            "option '{key}' has the value '{value}'. Use 'true' or 'false'."
        )),
    }
}

/// The grid mode of the table options.
///
/// The three options are exclusive. No option gives `Strict` without a skip.
///
/// # Errors
///
/// Returns the text for the user, with no table name, for a bad bool value and for
/// more than one enabled option.
pub(crate) fn grid_mode(options: &HashMap<String, String>) -> Result<GridMode, String> {
    let skip = bool_option(options, SKIP)?;
    let inferred = bool_option(options, INFERRED)?;
    let dimensions = option(options, DIMENSIONS);

    let enabled: Vec<&str> = [
        (skip, SKIP),
        (inferred, INFERRED),
        (dimensions.is_some(), DIMENSIONS),
    ]
    .into_iter()
    .filter_map(|(on, key)| on.then_some(key))
    .collect();
    let only_one = format!("Enable only one of '{SKIP}', '{INFERRED}' and '{DIMENSIONS}'.");
    match enabled.as_slice() {
        [a, b] => {
            return Err(format!(
                "the options '{a}' and '{b}' are both enabled. {only_one}"
            ));
        }
        [a, b, c] => {
            return Err(format!(
                "the options '{a}', '{b}' and '{c}' are all enabled. {only_one}"
            ));
        }
        _ => {}
    }

    if let Some(list) = dimensions {
        let names = list
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_string)
            .collect();
        return Ok(GridMode::Given { names });
    }
    if inferred {
        return Ok(GridMode::Inferred);
    }
    Ok(GridMode::Strict { skip })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    fn given(names: &[&str]) -> GridMode {
        GridMode::Given {
            names: names.iter().map(|name| name.to_string()).collect(),
        }
    }

    #[test]
    fn no_option_is_strict() {
        let strict = Ok(GridMode::Strict { skip: false });
        assert_eq!(grid_mode(&options(&[])), strict);
        assert_eq!(
            grid_mode(&options(&[("skip_unbroadcastable", "false")])),
            strict
        );
    }

    #[test]
    fn each_option_gives_its_mode() {
        assert_eq!(
            grid_mode(&options(&[("skip_unbroadcastable", "TRUE")])),
            Ok(GridMode::Strict { skip: true })
        );
        assert_eq!(
            grid_mode(&options(&[(
                "format.skip_inferred_unbroadcastable",
                "true"
            )])),
            Ok(GridMode::Inferred)
        );
        assert_eq!(
            grid_mode(&options(&[("format.read_dimensions", " prof, level ,")])),
            Ok(given(&["prof", "level"]))
        );
        assert_eq!(
            grid_mode(&options(&[("read_dimensions", "")])),
            Ok(given(&[]))
        );
    }

    #[test]
    fn a_false_option_does_not_count() {
        let both = options(&[
            ("skip_unbroadcastable", "false"),
            ("skip_inferred_unbroadcastable", "true"),
        ]);
        assert_eq!(grid_mode(&both), Ok(GridMode::Inferred));
    }

    #[test]
    fn two_enabled_options_are_an_error() {
        let both = options(&[
            ("read_dimensions", "prof"),
            ("skip_unbroadcastable", "true"),
        ]);
        assert_eq!(
            grid_mode(&both).unwrap_err(),
            "the options 'skip_unbroadcastable' and 'read_dimensions' are both enabled. \
             Enable only one of 'skip_unbroadcastable', 'skip_inferred_unbroadcastable' \
             and 'read_dimensions'."
        );
    }

    #[test]
    fn three_enabled_options_are_an_error() {
        let all = options(&[
            ("read_dimensions", "prof"),
            ("skip_unbroadcastable", "true"),
            ("skip_inferred_unbroadcastable", "true"),
        ]);
        let error = grid_mode(&all).unwrap_err();
        assert!(
            error.starts_with(
                "the options 'skip_unbroadcastable', 'skip_inferred_unbroadcastable' and \
                 'read_dimensions' are all enabled. Enable only one of"
            ),
            "{error}"
        );
    }

    #[test]
    fn a_bad_bool_is_an_error() {
        let error = grid_mode(&options(&[("skip_unbroadcastable", "maybe")])).unwrap_err();
        assert_eq!(
            error,
            "option 'skip_unbroadcastable' has the value 'maybe'. Use 'true' or 'false'."
        );
    }
}
