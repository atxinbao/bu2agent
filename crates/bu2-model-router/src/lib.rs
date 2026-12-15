//! Model drivers and streaming plumbing.
//! Modules move in from services/mock-gateway during R0,
//! one batch at a time.
pub mod model_store;
pub mod sse;
pub mod deepseek;
