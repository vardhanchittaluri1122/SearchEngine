//! PostgreSQL connection setup, sector routing, and shared application state.
use super::database::ensure_metadata_schema;
use super::models::*;
use anyhow::{bail, Context, Result};
use reqwest::Client;
use std::{collections::HashSet, env, sync::Arc, time::Duration};
use tokio::sync::{Mutex, Semaphore};
use tokio_postgres::{Client as PgClient, NoTls};

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) db: Arc<PgClient>,
    pub(crate) database_config: Arc<DatabaseConfig>,
    pub(crate) initialized_databases: Arc<Mutex<HashSet<String>>>,
    pub(crate) database_semaphore: Arc<Semaphore>,
    pub(crate) http: Client,
    pub(crate) text_embedding_url: String,
    pub(crate) configured_index: Option<String>,
    pub(crate) record_limit: usize,
    pub(crate) page_limit: usize,
    pub(crate) index_semaphore: Arc<Semaphore>,
    pub(crate) domain_similarity_threshold: f32,
}

#[derive(Clone)]
pub(crate) struct DatabaseConfig {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) user: String,
    pub(crate) password: String,
    pub(crate) default_database: String,
}

pub(crate) fn database_config_from_env() -> Result<DatabaseConfig> {
    let host = env::var("DB_HOST")
        .unwrap_or_else(|_| "localhost".to_string())
        .trim()
        .to_string();
    let port = env::var("DB_PORT")
        .unwrap_or_else(|_| "5432".to_string())
        .parse::<u16>()
        .context("DB_PORT must be a valid port number")?;
    let user = env::var("DB_USER")
        .context("DB_USER is required in .env")?
        .trim()
        .to_string();
    let password = env::var("DB_PASSWORD")
        .context("DB_PASSWORD is required in .env")?
        .trim()
        .to_string();
    let default_database = env::var("DB_NAME")
        .context("DB_NAME is required in .env")?
        .trim()
        .to_string();
    Ok(DatabaseConfig {
        host,
        port,
        user,
        password,
        default_database,
    })
}

pub(crate) async fn connect_database_to(config: &DatabaseConfig, name: &str) -> Result<PgClient> {
    let (client, connection) = tokio_postgres::Config::new()
        .host(&config.host)
        .port(config.port)
        .dbname(name)
        .user(&config.user)
        .password(&config.password)
        .connect(NoTls)
        .await
        .with_context(|| format!("could not connect to PostgreSQL database {name}"))?;
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            eprintln!("PostgreSQL connection ended: {error}");
        }
    });
    Ok(client)
}

pub(crate) fn database_for_sector(
    sector: Option<&str>,
    requested: Option<&str>,
    default: &str,
) -> Result<String> {
    let name = requested
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            let sector = sector.map(str::trim).unwrap_or("").to_ascii_lowercase();
            match sector.as_str() {
                "health" => "searchengine_health".to_string(),
                "technology" => "searchengine_db".to_string(),
                "" => default.to_string(),
                _ => format!("searchengine_{sector}"),
            }
        });
    if name.len() > 63
        || !name.starts_with("searchengine_")
        || !name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    {
        bail!("database_name must be a lowercase searchengine_* database name");
    }
    Ok(name)
}

pub(crate) async fn connect_request_database(
    state: &AppState,
    sector: Option<&str>,
    requested: Option<&str>,
) -> Result<(PgClient, tokio::sync::OwnedSemaphorePermit)> {
    let name = database_for_sector(sector, requested, &state.database_config.default_database)?;
    let permit = state
        .database_semaphore
        .clone()
        .acquire_owned()
        .await
        .context("database concurrency limiter is closed")?;
    let client = connect_database_to(&state.database_config, &name).await?;
    {
        let mut initialized = state.initialized_databases.lock().await;
        if !initialized.contains(&name) {
            ensure_metadata_schema(&client)
                .await
                .with_context(|| format!("could not initialize metadata tables in {name}"))?;
            initialized.insert(name);
        }
    }
    Ok((client, permit))
}

pub(crate) fn parse_limit(name: &str, default: usize, max: usize) -> Result<usize> {
    let value = env::var(name)
        .unwrap_or_else(|_| default.to_string())
        .parse::<usize>()
        .with_context(|| format!("{name} must be a positive integer"))?;
    if value == 0 || value > max {
        bail!("{name} must be between 1 and {max}");
    }
    Ok(value)
}

pub(crate) async fn build_state() -> Result<AppState> {
    dotenvy::dotenv().ok();
    let database_config = database_config_from_env()?;
    let db = connect_database_to(&database_config, &database_config.default_database).await?;
    ensure_metadata_schema(&db).await?;
    let domain_similarity_threshold = env::var("CC_DOMAIN_SIMILARITY_THRESHOLD")
        .unwrap_or_else(|_| "0.35".to_string())
        .parse::<f32>()
        .context("CC_DOMAIN_SIMILARITY_THRESHOLD must be a number from 0 to 1")?;
    if !(0.0..=1.0).contains(&domain_similarity_threshold) {
        bail!("CC_DOMAIN_SIMILARITY_THRESHOLD must be between 0 and 1");
    }
    Ok(AppState {
        db: Arc::new(db),
        database_config: Arc::new(database_config.clone()),
        initialized_databases: Arc::new(Mutex::new(HashSet::from([database_config
            .default_database
            .clone()]))),
        database_semaphore: Arc::new(Semaphore::new(parse_limit(
            "DB_MAX_ACTIVE_REQUESTS",
            20,
            100,
        )?)),
        http: Client::builder()
            .timeout(Duration::from_secs(180))
            .user_agent("SearchEngineWork-rust-crawler/0.2 (Common Crawl index client)")
            .build()?,
        text_embedding_url: env::var("PYTHON_EMBED_TEXTS_URL").unwrap_or_else(|_| {
            "http://localhost:8000/internal/v1/commoncrawl/embed-texts".to_string()
        }),
        configured_index: env::var("CC_INDEX_URL")
            .ok()
            .filter(|v| !v.trim().is_empty()),
        record_limit: parse_limit("CC_RECORD_LIMIT", DEFAULT_RECORD_LIMIT, 100)?,
        page_limit: parse_limit("CC_PAGE_LIMIT", DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT)?,
        index_semaphore: Arc::new(Semaphore::new(parse_limit(
            "CC_MAX_PARALLEL_DOMAINS",
            2,
            5,
        )?)),
        domain_similarity_threshold,
    })
}
