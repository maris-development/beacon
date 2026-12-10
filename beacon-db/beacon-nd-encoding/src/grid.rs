//! The grid of one nd record batch: the rule that selects it.

/// The key of a candidate grid. Tuples compare in order, and a larger key wins.
type GridKey = (bool, u128, u128, u128);

/// The dimension list that a scan with no given grid reads, or `None` when each
/// list is inside the longest list.
///
/// `lists` has the dimension names of each variable. `size_of` gives the size of a
/// dimension. Each list of rank 1 or more is a candidate, and a later candidate wins
/// only with a strictly larger key: (1) more than 0 rows, (2) the count of variables
/// of rank 1 or more that the grid keeps, (3) the count of variables with exactly this
/// list, (4) the row count of the grid. `rows_first` puts the row count before the two
/// variable counts.
pub fn pick_grid<'a>(
    lists: &[Vec<&'a str>],
    size_of: &dyn Fn(&str) -> usize,
    rows_first: bool,
) -> Option<Vec<&'a str>> {
    // `max_by_key` gives the last list of the highest rank.
    let max_dims = lists.iter().max_by_key(|dims| dims.len())?;
    let needs_narrowing = lists
        .iter()
        .any(|dims| !dims.iter().all(|d| max_dims.contains(d)));
    if !needs_narrowing {
        return None;
    }

    let mut candidates: Vec<&Vec<&str>> = Vec::new();
    for dims in lists {
        if !dims.is_empty() && !candidates.contains(&dims) {
            candidates.push(dims);
        }
    }

    // Rank-0 variables fit each grid, so they do not count.
    let score = |c: &[&str]| -> u128 {
        lists
            .iter()
            .filter(|dims| !dims.is_empty() && dims.iter().all(|d| c.contains(d)))
            .count() as u128
    };
    let exact_count =
        |c: &[&str]| -> u128 { lists.iter().filter(|dims| dims.as_slice() == c).count() as u128 };
    // A row count that does not fit stays at the maximum.
    let grid_rows = |c: &[&str]| -> u128 {
        c.iter()
            .map(|d| size_of(d) as u128)
            .fold(1, u128::saturating_mul)
    };
    let key = |c: &[&str]| -> GridKey {
        let rows = grid_rows(c);
        if rows_first {
            (rows > 0, rows, score(c), exact_count(c))
        } else {
            (rows > 0, score(c), exact_count(c), rows)
        }
    };

    let mut best: Option<(GridKey, &Vec<&str>)> = None;
    for candidate in candidates {
        let candidate_key = key(candidate);
        // An equal key keeps the earlier candidate.
        if best
            .as_ref()
            .is_none_or(|(best_key, _)| candidate_key > *best_key)
        {
            best = Some((candidate_key, candidate));
        }
    }
    best.map(|(_, dims)| dims.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sizes(name: &str) -> usize {
        match name {
            "lat" => 2,
            "lon" => 3,
            "depth" => 4,
            "empty" => 0,
            _ => 1,
        }
    }

    #[test]
    fn lists_inside_the_longest_list_need_no_grid() {
        let lists = vec![vec!["lat"], vec!["lat", "lon"], vec![]];
        assert_eq!(pick_grid(&lists, &sizes, false), None);
    }

    #[test]
    fn the_list_that_keeps_the_most_variables_wins() {
        let lists = vec![vec!["depth"], vec!["lat"], vec!["lat", "lon"]];
        assert_eq!(pick_grid(&lists, &sizes, false), Some(vec!["lat", "lon"]));
    }

    #[test]
    fn the_row_count_breaks_a_tie_and_an_equal_key_keeps_the_earlier_list() {
        let lists = vec![vec!["lat"], vec!["lon"]];
        // Both keep one variable; lon has more rows.
        assert_eq!(pick_grid(&lists, &sizes, false), Some(vec!["lon"]));
        // x and y both have size 1.
        let lists = vec![vec!["x"], vec!["y"]];
        assert_eq!(pick_grid(&lists, &sizes, false), Some(vec!["x"]));
    }

    #[test]
    fn a_list_of_no_rows_loses() {
        let lists = vec![vec!["empty"], vec!["empty"], vec!["lat"]];
        assert_eq!(pick_grid(&lists, &sizes, false), Some(vec!["lat"]));
    }

    #[test]
    fn rows_first_prefers_the_larger_grid() {
        let lists = vec![vec!["lat"], vec!["lat"], vec!["depth"]];
        assert_eq!(pick_grid(&lists, &sizes, false), Some(vec!["lat"]));
        assert_eq!(pick_grid(&lists, &sizes, true), Some(vec!["depth"]));
    }
}
