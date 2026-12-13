//! Zero-allocation, `#![forbid(unsafe_code)]` Rust 2024 Hot-Plane engine sharing Aeron `/dev/shm` and SBE with Java.
#![forbid(unsafe_code)]

pub mod book_builder;
pub mod config;
pub mod feed_handler;
pub mod mold_udp64;
pub mod order_slab;
pub mod reorder_buffer;
pub mod symbol_book;
