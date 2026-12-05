//! Small shared helpers for URL, query, and vector handling.
use super::errors::ApiError;
use super::*;
use anyhow::{anyhow, bail, Result};
use axum::http::StatusCode;
use url::Url;

pub(crate) fn embedding_literal(values: &[f32]) -> Result<String, ApiError> {
    vector_literal(values).map_err(|error| ApiError(StatusCode::BAD_REQUEST, error.to_string()))
}

pub(crate) fn vector_literal(values: &[f32]) -> Result<String> {
    if values.len() != 384 || values.iter().any(|value| !value.is_finite()) {
        bail!("embedding must contain 384 finite numbers");
    }
    Ok(format!(
        "[{}]",
        values
            .iter()
            .map(|value| value.to_string())
            .collect::<Vec<_>>()
            .join(",")
    ))
}

pub(crate) fn clean_keywords(values: &[String]) -> Vec<String> {
    let mut result = Vec::new();
    for value in values {
        let word = value.trim().to_lowercase();
        if (word.chars().count() > 1 || matches!(word.as_str(), "c" | "c++" | "c#"))
            && !result.contains(&word)
        {
            result.push(word);
        }
        if result.len() >= 20 {
            break;
        }
    }
    result
}

pub(crate) fn normalize_sector(value: Option<String>) -> Option<String> {
    value
        .map(|v| v.trim().to_lowercase())
        .filter(|v| v == "technology" || v == "health")
}

pub(crate) fn normalize_domain(value: &str) -> Result<String> {
    let raw = value.trim();
    if raw.is_empty() {
        bail!("domain cannot be empty");
    }
    let parsed = Url::parse(raw)
        .or_else(|_| Url::parse(&format!("https://{raw}")))
        .with_context(|| format!("invalid domain: {raw}"))?;
    if parsed.username() != ""
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        bail!("domain must not contain credentials, query, or fragment");
    }
    if parsed.path() != "/" {
        bail!("send a hostname or origin, without a path");
    }
    Ok(parsed
        .host_str()
        .ok_or_else(|| anyhow!("domain has no hostname"))?
        .trim_end_matches('.')
        .to_ascii_lowercase())
}

pub(crate) fn make_snippet(text: &str, keywords: &[&str]) -> String {
    let normalized = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let lower = normalized.to_lowercase();
    let pos = keywords
        .iter()
        .filter_map(|word| lower.find(word))
        .min()
        .unwrap_or(0);
    let start = pos.saturating_sub(160).min(normalized.len());
    let end = (start + 500).min(normalized.len());
    let mut snippet = normalized
        .get(start..end)
        .unwrap_or(&normalized)
        .to_string();
    if start > 0 {
        snippet.insert_str(0, "…");
    }
    if end < normalized.len() {
        snippet.push('…');
    }
    snippet
}

pub(crate) fn host_from_url(value: &str) -> String {
    Url::parse(value)
        .ok()
        .and_then(|url| url.host_str().map(str::to_string))
        .unwrap_or_default()
}

pub(crate) fn index_id_from_url(url: &str) -> String {
    url.trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or("unknown")
        .trim_end_matches("-index")
        .to_string()
}

pub(crate) fn url_keyword_score(url: &str, keywords: &[String]) -> usize {
    let Ok(parsed) = Url::parse(url) else {
        return 0;
    };
    let path = format!(
        "{}?{}",
        parsed.path().to_ascii_lowercase(),
        parsed.query().unwrap_or("")
    );
    keywords
        .iter()
        .filter(|word| word.len() > 1 && path.contains(&word.to_ascii_lowercase()))
        .count()
}

pub(crate) fn strip_url_fragment(value: &str) -> String {
    match Url::parse(value) {
        Ok(mut url) => {
            url.set_fragment(None);
            url.to_string()
        }
        Err(_) => value.to_string(),
    }
}
