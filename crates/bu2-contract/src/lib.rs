//! Shared cross-crate contracts for bu2agent.
//!
//! R0 skeleton: only the privacy scope enum lives here so far.
//! Larger contracts (`SearchableItem`, `BiTemporalEdge`, …) are
//! extracted on demand in later batches, never pre-written.

/// Privacy scope of a stored chunk or fact (R1).
/// `LocalOnly` data never goes to a cloud model or a cloud
/// mirror; `CloudAllowed` data may leave the machine only
/// after the egress redaction gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrivacyScope {
    CloudAllowed,
    LocalOnly,
}
