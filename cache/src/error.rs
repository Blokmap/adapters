use std::error::Error;
use std::fmt::{self, Display};
use std::sync::Arc;

use error_type::ErrorType;

/// Any possible error when getting values from a
/// [`Provider`](crate::Provider)
///
/// `E` is the error type of the [`Source`](crate::Source) backing the
/// provider
#[derive(Debug)]
pub enum ProviderError<E> {
	/// The source has no value for the requested key
	NotFound { resource: &'static str },
	/// The source failed to load the value
	Source(E),
	/// An error shared between multiple callers waiting on the same load
	Shared(Arc<Self>),
}

impl<E> ProviderError<E> {
	/// Build a not found error for the values named `resource`, see
	/// [`Source::NAME`](crate::Source::NAME)
	#[inline]
	#[must_use]
	pub fn not_found(resource: &'static str) -> Self {
		Self::NotFound { resource }
	}

	/// Whether this is a [`NotFound`](Self::NotFound) error, looking through
	/// [shared](Self::Shared) errors
	#[inline]
	#[must_use]
	pub fn is_not_found(&self) -> bool { self.not_found_resource().is_some() }

	/// The name of the values that were not found, if this is a
	/// [`NotFound`](Self::NotFound) error, looking through
	/// [shared](Self::Shared) errors
	#[inline]
	#[must_use]
	pub fn not_found_resource(&self) -> Option<&'static str> {
		match self {
			Self::NotFound { resource } => Some(resource),
			Self::Source(_) => None,
			Self::Shared(inner) => inner.not_found_resource(),
		}
	}

	/// The error of the source, if this is one, looking through
	/// [shared](Self::Shared) errors
	#[inline]
	#[must_use]
	pub fn source_error(&self) -> Option<&E> {
		match self {
			Self::NotFound { .. } => None,
			Self::Source(e) => Some(e),
			Self::Shared(inner) => inner.source_error(),
		}
	}

	/// Take ownership of a shared error if this was its last reference
	#[inline]
	#[must_use]
	pub fn unshare(err: Arc<Self>) -> Self {
		Arc::try_unwrap(err).unwrap_or_else(Self::Shared)
	}
}

impl<E: Display> Display for ProviderError<E> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::NotFound { resource } => write!(f, "{resource} not found"),
			Self::Source(e) => e.fmt(f),
			Self::Shared(inner) => inner.fmt(f),
		}
	}
}

impl<E: Error + 'static> Error for ProviderError<E> {
	fn source(&self) -> Option<&(dyn Error + 'static)> {
		// Transparent, like `#[error(transparent)]`
		match self {
			Self::NotFound { .. } => None,
			Self::Source(e) => e.source(),
			Self::Shared(inner) => inner.source(),
		}
	}
}

impl<E: ErrorType> ErrorType for ProviderError<E> {
	fn error_type(&self) -> &'static str {
		match self {
			Self::NotFound { .. } => "not_found",
			Self::Source(e) => e.error_type(),
			Self::Shared(inner) => inner.error_type(),
		}
	}
}
