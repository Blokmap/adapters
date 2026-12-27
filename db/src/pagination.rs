use crate::{DbQueryError, DbQueryResult};

// Hard limit for returned rows in a query.
// Allows efficient pagination in backend.
pub const QUERY_HARD_LIMIT: i64 = 500;

/// A paginated data tuple containing:
/// - total number of items (without pagination)
/// - whether the result set was truncated due to hitting the hard limit
/// - the actual items in the current page
pub type PaginatedData<T> = (usize, bool, T);

#[derive(Clone, Copy, Debug)]
pub struct PaginationConfig {
	pub limit:  usize,
	pub offset: usize,
}

/// Perform in-memory pagination on a vector of items, returning a paginated
/// data tuple. Performance depends on the `QUERY_HARD_LIMIT` constant
/// controlling the maximum number of items returned in a single query.
#[inline]
pub fn manual_pagination<T>(
	items: Vec<T>,
	cfg: &PaginationConfig,
) -> DbQueryResult<PaginatedData<Vec<T>>> {
	let total = items.len();

	if total == 0 {
		let data = (total, false, items);

		return Ok(data);
	}

	if cfg.offset >= total {
		return Err(DbQueryError::PaginationOffsetTooLarge {
			offset:   cfg.offset,
			data_len: total,
		});
	}

	#[allow(clippy::cast_possible_truncation)]
	let truncated = total == (QUERY_HARD_LIMIT as usize);

	let items = items.into_iter().skip(cfg.offset).take(cfg.limit).collect();

	let data = (total, truncated, items);

	Ok(data)
}

#[cfg(test)]
mod tests {
	use super::*;

	fn page(offset: usize, limit: usize) -> DbQueryResult<Vec<i32>> {
		let cfg = PaginationConfig { limit, offset };

		manual_pagination((0..10).collect(), &cfg).map(|(.., items)| items)
	}

	#[test]
	fn pages_take_at_most_the_limit_from_the_offset() {
		assert_eq!(page(2, 3).unwrap(), vec![2, 3, 4]);
		assert_eq!(page(8, 5).unwrap(), vec![8, 9]);
		assert!(page(10, 3).is_err());

		let cfg = PaginationConfig { limit: 3, offset: 5 };
		let empty = manual_pagination(Vec::<i32>::new(), &cfg).unwrap();
		assert_eq!(empty, (0, false, vec![]));
	}
}
