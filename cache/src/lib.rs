//! Caching of keyed values loaded from an arbitrary [`Source`]
//!
//! - [`CacheKey`]: identifies a value and names the cache it lives in
//! - [`Source`]: loads values for a batch of keys (a database, an HTTP API, …)
//! - [`Provider`]: hands out values, either straight from a source
//!   ([`FreshProvider`]) or through the caches in a [`Caches`] registry
//!   ([`CachingProvider`])
//! - [`ManagedCache`]: a moka cache that can be reconfigured at runtime

#[macro_use]
extern crate tracing;

use otel::build_target;

const TARGET: &str = build_target!("core", "cache", "client");

mod attributes;
mod error;
mod generic;
mod key;
mod managed;
mod metrics;
mod provider;
mod registry;
mod source;

pub use attributes::*;
pub use error::*;
pub use generic::*;
pub use key::*;
pub use managed::*;
pub use metrics::{CacheMetricsService, CacheOutcome};
pub use provider::*;
pub use registry::*;
pub use source::*;
