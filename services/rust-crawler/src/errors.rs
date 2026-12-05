//! HTTP error mapping for crawler endpoints.
use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};

pub(crate) struct ApiError(pub(crate) StatusCode, pub(crate) String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(serde_json::json!({"error": self.1}))).into_response()
    }
}

pub(crate) fn internal_error(error: anyhow::Error) -> ApiError {
    eprintln!("Crawler request failed: {error:#}");
    ApiError(
        StatusCode::BAD_GATEWAY,
        "crawler or database operation failed".to_string(),
    )
}
