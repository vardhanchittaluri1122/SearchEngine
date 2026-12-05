//! SearchEngine Rust crawler executable.
//!
//! Endpoint handlers, Common Crawl workflows, PostgreSQL access, shared state,
//! and data models live in separate modules to make the service easier to read.

use anyhow::{Context, Result};
use std::env;

mod api;
mod commoncrawl;
mod database;
mod errors;
mod livecrawl;
mod models;
mod page_indexing;
mod state;
mod utils;

#[tokio::main]
async fn main() -> Result<()> {
    let state = state::build_state().await?;
    let address = env::var("CRAWLER_LISTEN_ADDR").unwrap_or_else(|_| match env::var("PORT") {
        Ok(port) if !port.trim().is_empty() => format!("0.0.0.0:{port}"),
        _ => "127.0.0.1:8081".to_string(),
    });
    let listener = tokio::net::TcpListener::bind(&address)
        .await
        .with_context(|| format!("could not bind crawler service to {address}"))?;
    println!("Rust crawler listening on http://{address}");
    axum::serve(listener, api::router(state))
        .await
        .context("crawler HTTP server failed")?;
    Ok(())
}
