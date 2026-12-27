use std::fmt::Debug;
use std::hash::Hash;

/// The bounds for a key of a value that can be loaded from a
/// [`Source`](crate::Source) and cached in [`Caches`](crate::Caches)
///
/// Implemented for every type meeting them. What a key loads, and the name
/// of its cache, are defined by its [`Source`](crate::Source): that way a
/// crate can use keys defined elsewhere (eg. IDs from a schema crate) without
/// running into the orphan rule.
///
/// Keys are [`Copy`] so that providers never have to clone or allocate to
/// pass them around. Lookups with unbounded keys (eg. text searches) should
/// not be cache keys, they should load the IDs they match and fetch those
/// instead
pub trait CacheKey:
	Copy + Debug + Eq + Ord + Hash + Send + Sync + 'static
{
}

impl<T> CacheKey for T where
	T: Copy + Debug + Eq + Ord + Hash + Send + Sync + 'static
{
}
