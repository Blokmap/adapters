use otel::build_attr;

pub const CACHE_SYSTEM_NAME: &str = build_attr!("cache", "system", "name");
pub const CACHE_COLLECTION_NAME: &str =
	build_attr!("cache", "collection", "name");
pub const CACHE_OPERATION_NAME: &str =
	build_attr!("cache", "operation", "name");
pub const CACHE_KEY: &str = build_attr!("cache", "key");
pub const CACHE_HIT: &str = build_attr!("cache", "hit");
pub const CACHE_KEYS_COUNT: &str = build_attr!("cache", "keys", "count");
pub const CACHE_HITS_COUNT: &str = build_attr!("cache", "hits", "count");
pub const CACHE_MISSES_COUNT: &str = build_attr!("cache", "misses", "count");
pub const CACHE_COALESCED_COUNT: &str =
	build_attr!("cache", "coalesced", "count");
/// Outcome of a cache lookup: `hit`, `miss` or `coalesced`
pub const CACHE_OUTCOME: &str = build_attr!("cache", "outcome");
/// Why a cache entry was evicted: `expired`, `size`, `explicit` or `replaced`
pub const CACHE_EVICTION_CAUSE: &str =
	build_attr!("cache", "eviction", "cause");
