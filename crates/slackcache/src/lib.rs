//! Offline Slack cache stored as one OneDrive folder per device.
//!
//! The Rust workspace replaces the Python package at cutover. Until that PR,
//! this crate lives beside `src/slack_cache_mcp` and Python CI stays in place.
//! Version file names are the existing `content_sha256` (see `hashmsg`), so an
//! import can prove it kept every old version. Lexical search is in memory.
//! ONNX embeddings are copied as `emb/*.f32`; a query embedder is optional and
//! not required to verify a restored archive.

pub mod bounds;
pub mod canon;
pub mod catalog;
pub mod error;
pub mod harvest;
pub mod hashmsg;
pub mod import;
pub mod mcp;
pub mod model;
pub mod search;
pub mod settle;
pub mod stamp;
pub mod stats;
pub mod store;
pub mod verify;

pub use error::{Error, Result};
