//! The rule that maps a `LOCATION` text to an object store and a path in it.

use datafusion::error::Result;
use datafusion::execution::object_store::ObjectStoreUrl;

/// A `LOCATION` as an object store and a path in that store.
#[derive(Debug, Clone, PartialEq)]
pub struct Location {
    /// The URL of the store. `None` for a path of the local machine.
    pub store_url: Option<ObjectStoreUrl>,
    /// The path in the store, with glob characters unchanged. No leading `/` in a store.
    pub path: String,
}

/// True for `/x`, `\x`, `C:\x` and `C:/x`.
fn is_absolute_path(location: &str) -> bool {
    let bytes = location.as_bytes();
    location.starts_with(['/', '\\'])
        || (bytes.len() >= 3
            && bytes[0].is_ascii_alphabetic()
            && bytes[1] == b':'
            && matches!(bytes[2], b'/' | b'\\'))
}

/// The URL scheme of `location`, without `://`. A text with no valid scheme gives `None`.
///
/// scheme = ALPHA *( ALPHA / DIGIT / "+" / "-" / "." ), with two characters or more.
pub fn scheme_of(location: &str) -> Option<&str> {
    split_scheme(location).map(|(scheme, _)| scheme)
}

/// Splits `scheme://rest`. A text with no valid scheme gives `None`.
fn split_scheme(location: &str) -> Option<(&str, &str)> {
    let (scheme, rest) = location.split_once("://")?;
    // One letter is a Windows drive.
    let valid = scheme.len() > 1
        && scheme.starts_with(|c: char| c.is_ascii_alphabetic())
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
    valid.then_some((scheme, rest))
}

/// Resolves `location` for a Beacon with the datasets store `datasets_url`, or with none.
///
/// - A relative location is a path in the datasets store.
/// - An absolute path is a path in the datasets store, without the leading `/` or drive.
/// - `datasets://a/b` and `datasets:///a/b` are the path `a/b` in the datasets store.
/// - A location with another scheme gives the store `scheme://authority` and its path.
///   The path keeps a query string and percent codes as text.
/// - Without a datasets store, a location with no scheme stays, with no store.
pub fn resolve_location(datasets_url: Option<&ObjectStoreUrl>, location: &str) -> Result<Location> {
    let scheme = split_scheme(location);
    let Some(datasets_url) = datasets_url else {
        return Ok(match scheme {
            Some((scheme, rest)) => in_own_store(scheme, rest)?,
            None => Location {
                store_url: None,
                path: location.to_string(),
            },
        });
    };
    let path = match scheme {
        // The registry keys a store by scheme and authority, so the first segment is path.
        Some((scheme, rest)) if scheme.eq_ignore_ascii_case("datasets") => {
            rest.trim_start_matches('/').to_string()
        }
        Some((scheme, rest)) => return in_own_store(scheme, rest),
        None => strip_root(location).unwrap_or_else(|| location.to_string()),
    };
    Ok(Location {
        store_url: Some(datasets_url.clone()),
        path,
    })
}

/// Gives an absolute path as a path in the datasets store: no drive, no leading separator, `/` only.
/// A path that is not absolute gives `None`.
pub fn strip_root(location: &str) -> Option<String> {
    if !is_absolute_path(location) {
        return None;
    }
    let bytes = location.as_bytes();
    let rest = match bytes.get(1) {
        Some(b':') if bytes[0].is_ascii_alphabetic() => &location[2..],
        _ => location,
    };
    Some(rest.trim_start_matches(['/', '\\']).replace('\\', "/"))
}

/// Gives the store `scheme://authority` and the path after the authority.
fn in_own_store(scheme: &str, rest: &str) -> Result<Location> {
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    Ok(Location {
        store_url: Some(ObjectStoreUrl::parse(format!("{scheme}://{authority}"))?),
        path: path.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolved(datasets: Option<&str>, location: &str) -> (Option<String>, String) {
        let datasets = datasets.map(|url| ObjectStoreUrl::parse(url).unwrap());
        let found = resolve_location(datasets.as_ref(), location).unwrap();
        (
            found.store_url.map(|url| url.as_str().to_string()),
            found.path,
        )
    }

    #[test]
    fn locations_resolve_against_the_datasets_store() {
        let datasets = Some("datasets:///".to_string());
        for (location, store, path) in [
            (
                "example-shards/part_*.lance",
                datasets.clone(),
                "example-shards/part_*.lance",
            ),
            (
                "datasets://example-shards/part_*.lance",
                datasets.clone(),
                "example-shards/part_*.lance",
            ),
            ("datasets:///a/b", datasets.clone(), "a/b"),
            ("DATASETS://obs/a", datasets.clone(), "obs/a"),
            (
                "s3://bucket/a/b.parquet",
                Some("s3://bucket/".to_string()),
                "a/b.parquet",
            ),
            ("s3://bucket", Some("s3://bucket/".to_string()), ""),
            (
                "https://example.com/api",
                Some("https://example.com/".to_string()),
                "api",
            ),
            (
                "/beacon/data/x.lance",
                datasets.clone(),
                "beacon/data/x.lance",
            ),
            (r"C:\data\x.lance", datasets.clone(), "data/x.lance"),
            ("C:/data/x.lance", datasets.clone(), "data/x.lance"),
            ("C://data/x", datasets.clone(), "data/x"),
            (
                "file:///beacon/data/x",
                Some("file:///".to_string()),
                "beacon/data/x",
            ),
        ] {
            assert_eq!(
                resolved(Some("datasets://"), location),
                (store, path.to_string()),
                "{location}"
            );
        }
    }

    #[test]
    fn datasets_scheme_maps_to_the_datasets_store() {
        let datasets = Some("datasets:///".to_string());
        assert_eq!(
            resolved(Some("datasets://"), "datasets://obs/a"),
            (datasets.clone(), "obs/a".to_string())
        );
        assert_eq!(
            resolved(Some("datasets://"), "DATASETS:///obs/a"),
            (datasets, "obs/a".to_string())
        );
    }

    #[test]
    fn an_absolute_path_resolves_in_the_datasets_store() {
        assert_eq!(
            resolved(Some("datasets://"), "/obs/a"),
            (Some("datasets:///".to_string()), "obs/a".to_string())
        );
        for location in [r"\obs\a", "C:/obs/a", r"C:\obs\a"] {
            assert_eq!(
                resolved(Some("datasets://"), location),
                (Some("datasets:///".to_string()), "obs/a".to_string()),
                "{location}"
            );
        }
        assert_eq!(resolved(None, "/obs/a"), (None, "/obs/a".to_string()));
    }

    #[test]
    fn a_scheme_resolves_in_its_own_store() {
        let bucket = Some("s3://bucket/".to_string());
        assert_eq!(
            resolved(Some("s3://bucket"), "obs/a"),
            (bucket.clone(), "obs/a".to_string())
        );
        assert_eq!(
            resolved(Some("s3://bucket"), "s3://bucket/obs/a"),
            (bucket, "obs/a".to_string())
        );
        assert_eq!(
            resolved(Some("s3://bucket"), "s3://other/obs/a"),
            (Some("s3://other/".to_string()), "obs/a".to_string())
        );
    }

    #[test]
    fn a_relative_location_stays_without_a_datasets_store() {
        assert_eq!(resolved(None, "a/b"), (None, "a/b".to_string()));
        assert_eq!(
            resolved(None, "s3://bucket/a"),
            (Some("s3://bucket/".to_string()), "a".to_string())
        );
    }

    #[test]
    fn a_scheme_after_a_root_or_datasets_prefix_stays_in_the_datasets_store() {
        for location in [
            "/s3://probe/a.parquet",
            "C:/s3://probe/a.parquet",
            "datasets://s3://probe/a.parquet",
            "datasets:///s3://probe/a.parquet",
        ] {
            let (store, _) = resolved(Some("datasets://"), location);
            assert_eq!(store.as_deref(), Some("datasets:///"), "{location}");
        }
    }
}
