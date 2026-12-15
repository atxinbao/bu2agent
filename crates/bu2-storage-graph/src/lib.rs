//! Single-file SQLite storage and graph tables.
//! Modules move in from services/mock-gateway during R0,
//! one batch at a time.
pub mod chat_store;
pub mod code_search;
pub mod execution_store;
pub mod feed_store;
pub mod location_store;
pub mod node_store;
pub mod peer_store;
pub mod project_store;
pub mod patch_store;
pub mod session_store;
pub mod space_store;
pub mod task_store;
pub mod voice_store;
pub mod worktree_store;
pub mod sqlite_store;
pub mod mail_owner;
pub mod memory_store;
pub mod plan_store;
pub mod policy_store;
pub mod swarm_store;
