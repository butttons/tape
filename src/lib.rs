//! tape-cli library crate.
//!
//! Everything the binary does lives here so integration tests (`tests/`) can
//! import the same APIs:
//!
//! ```ignore
//! use tape_cli::config::Config;
//! use tape_cli::db::{Db, SessionRow};
//! ```

pub mod adapters;
pub mod commands;
pub mod config;
pub mod context;
pub mod db;
pub mod format;
pub mod guide;
pub mod mcp;
pub mod sync;
