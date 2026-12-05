//! Text chunking, embedding, and storage for extracted pages.
use super::models::{TextEmbeddingRequest, TextEmbeddingResponse};
use super::state::AppState;
use super::utils::vector_literal;
use anyhow::{bail, Context, Result};
pub(crate) async fn store_page_chunks(
    state: &AppState,
    page_id: i64,
    title: Option<&str>,
    description: Option<&str>,
    content: &str,
) -> Result<usize> {
    let chunks = make_page_chunks(title, description, content);
    if chunks.is_empty() {
        state
            .db
            .execute(
                "DELETE FROM public.web_page_chunks WHERE page_id=$1",
                &[&page_id],
            )
            .await?;
        return Ok(0);
    }
    let embeddings = embed_page_chunks(state, &chunks).await?;
    state
        .db
        .execute(
            "DELETE FROM public.web_page_chunks WHERE page_id=$1",
            &[&page_id],
        )
        .await?;
    for (index, (chunk, embedding)) in chunks.iter().zip(embeddings.iter()).enumerate() {
        let vector = vector_literal(embedding)?;
        state.db.execute(
            "INSERT INTO public.web_page_chunks (page_id, chunk_index, chunk_text, embedding) VALUES ($1,$2,$3,$4::text::vector)",
            &[&page_id, &(index as i32), chunk, &vector],
        ).await.context("could not store semantic page chunk")?;
    }
    Ok(chunks.len())
}

pub(crate) fn make_page_chunks(
    title: Option<&str>,
    description: Option<&str>,
    content: &str,
) -> Vec<String> {
    const CHUNK_WORDS: usize = 80;
    const OVERLAP_WORDS: usize = 16;
    let title = title.unwrap_or("").trim();
    let description = description.unwrap_or("").trim();
    let context = format!("Title: {title}\nDescription: {description}");
    let words: Vec<&str> = content.split_whitespace().collect();
    if words.is_empty() {
        return if !title.is_empty() || !description.is_empty() {
            vec![context]
        } else {
            Vec::new()
        };
    }
    let mut chunks = Vec::new();
    let mut start = 0usize;
    while start < words.len() {
        let end = (start + CHUNK_WORDS).min(words.len());
        chunks.push(format!("{context}\n{}", words[start..end].join(" ")));
        if end == words.len() {
            break;
        }
        start = end.saturating_sub(OVERLAP_WORDS);
    }
    chunks
}

pub(crate) async fn embed_page_chunks(
    state: &AppState,
    chunks: &[String],
) -> Result<Vec<Vec<f32>>> {
    let mut embeddings = Vec::with_capacity(chunks.len());
    for batch in chunks.chunks(64) {
        let response = state
            .http
            .post(&state.text_embedding_url)
            .json(&TextEmbeddingRequest { texts: batch })
            .send()
            .await
            .context("Python page-embedding request failed")?
            .error_for_status()
            .context("Python page-embedding endpoint returned an error")?;
        let result: TextEmbeddingResponse = response
            .json()
            .await
            .context("Python page-embedding endpoint returned invalid JSON")?;
        if result.embeddings.len() != batch.len() {
            bail!("Python returned a different number of embeddings than page chunks");
        }
        for embedding in result.embeddings {
            vector_literal(&embedding)?;
            embeddings.push(embedding);
        }
    }
    Ok(embeddings)
}
