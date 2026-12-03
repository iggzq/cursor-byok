//! Persists Cursor request traces and artifacts.
use sqlx::{Row, Sqlite, Transaction};

use crate::{
    model::{CursorRunTraceArtifact, CursorRunTraceSummary},
    Result,
};

use super::{now_ms, BlobId, Store};

const MAX_REQUEST_PREVIEW_BYTES: usize = 32 * 1024;
const MAX_ARTIFACT_BYTES: usize = 256 * 1024;
const MAX_RESPONSE_BYTES_PER_TRACE: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug)]
pub(crate) struct BufferedCursorTraceChunk {
    pub(crate) source: String,
    pub(crate) data: Vec<u8>,
}

impl BufferedCursorTraceChunk {
    pub(crate) fn new(source: &str, data: &[u8]) -> Self {
        Self {
            source: source.into(),
            data: data.to_vec(),
        }
    }
}

impl Store {
    pub async fn start_cursor_trace_if_detailed(
        &self,
        request_id: &str,
        conversation_id: Option<&str>,
        route: &str,
        model_id: Option<&str>,
    ) -> Result<bool> {
        if self.cursor_trace_exists(request_id).await? {
            return Ok(true);
        }
        if !self.detailed_logging().await? {
            return Ok(false);
        }
        let _write = self.writes.lock().await;
        sqlx::query(
            "INSERT OR IGNORE INTO cursor_run_traces(
                request_id, conversation_id, route, model_id, status, received_at_ms
             ) VALUES (?, ?, ?, ?, 'running', ?)",
        )
        .bind(request_id)
        .bind(conversation_id)
        .bind(route)
        .bind(model_id)
        .bind(now_ms())
        .execute(&self.pool)
        .await?;
        Ok(true)
    }

    pub async fn cursor_trace_exists(&self, request_id: &str) -> Result<bool> {
        Ok(sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM cursor_run_traces WHERE request_id = ?)",
        )
        .bind(request_id)
        .fetch_one(&self.pool)
        .await?)
    }

    pub async fn append_cursor_trace_request(
        &self,
        request_id: &str,
        artifact_type: &str,
        source: &str,
        data: &[u8],
        metadata: &serde_json::Value,
    ) -> Result<()> {
        let request_bytes = data.len();
        // BidiAppend carries the complete conversation state on every append. The
        // protocol summary in metadata is enough for debugging, while persisting
        // the raw body grows the database by tens of gigabytes.
        let recorded: &[u8] = if artifact_type == "bidi_request" {
            &[]
        } else {
            &data[..request_bytes.min(MAX_REQUEST_PREVIEW_BYTES)]
        };
        let metadata_json =
            serde_json::to_string(&recorded_metadata(metadata, request_bytes, recorded.len()))?;
        let blob_id = BlobId::digest(recorded);
        let _write = self.writes.lock().await;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        Self::put_blob_tx(&mut tx, &blob_id, recorded, &[]).await?;
        Self::link_cursor_trace_artifact_tx(
            &mut tx,
            request_id,
            artifact_type,
            source,
            &blob_id,
            &metadata_json,
        )
        .await?;
        sqlx::query(
            "UPDATE cursor_run_traces
             SET request_bytes = request_bytes + ? WHERE request_id = ?",
        )
        .bind(as_i64(request_bytes))
        .bind(request_id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn append_cursor_trace_artifact(
        &self,
        request_id: &str,
        artifact_type: &str,
        source: &str,
        data: &[u8],
        metadata: &serde_json::Value,
    ) -> Result<()> {
        let original_bytes = data.len();
        let recorded = &data[..original_bytes.min(MAX_ARTIFACT_BYTES)];
        let metadata_json =
            serde_json::to_string(&recorded_metadata(metadata, original_bytes, recorded.len()))?;
        let blob_id = BlobId::digest(recorded);
        let _write = self.writes.lock().await;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        Self::put_blob_tx(&mut tx, &blob_id, recorded, &[]).await?;
        Self::link_cursor_trace_artifact_tx(
            &mut tx,
            request_id,
            artifact_type,
            source,
            &blob_id,
            &metadata_json,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn link_cursor_trace_artifact(
        &self,
        request_id: &str,
        artifact_type: &str,
        source: &str,
        blob_id: &BlobId,
        metadata: &serde_json::Value,
    ) -> Result<()> {
        let metadata_json = serde_json::to_string(metadata)?;
        let _write = self.writes.lock().await;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        Self::link_cursor_trace_artifact_tx(
            &mut tx,
            request_id,
            artifact_type,
            source,
            blob_id,
            &metadata_json,
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn link_cursor_trace_artifact_tx(
        tx: &mut Transaction<'_, Sqlite>,
        request_id: &str,
        artifact_type: &str,
        source: &str,
        blob_id: &BlobId,
        metadata_json: &str,
    ) -> Result<()> {
        let next: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), -1) + 1
             FROM cursor_run_trace_artifacts WHERE request_id = ?",
        )
        .bind(request_id)
        .fetch_one(&mut **tx)
        .await?;
        sqlx::query(
            "INSERT INTO cursor_run_trace_artifacts(
                request_id, seq, artifact_type, source, blob_id, metadata_json, created_at_ms
             ) VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(request_id)
        .bind(next)
        .bind(artifact_type)
        .bind(source)
        .bind(blob_id.as_bytes().as_slice())
        .bind(metadata_json)
        .bind(now_ms())
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    pub async fn start_cursor_trace_response(&self, request_id: &str, status: u16) -> Result<()> {
        let now = now_ms();
        let _write = self.writes.lock().await;
        sqlx::query(
            "UPDATE cursor_run_traces
             SET status = 'running', http_status = ?,
                 first_response_at_ms = COALESCE(first_response_at_ms, ?),
                 finished_at_ms = NULL, error_message = NULL
             WHERE request_id = ?",
        )
        .bind(status as i64)
        .bind(now)
        .bind(request_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn add_cursor_trace_response_chunk(
        &self,
        request_id: &str,
        source: &str,
        data: &[u8],
    ) -> Result<()> {
        self.add_cursor_trace_response_chunks(
            request_id,
            &[BufferedCursorTraceChunk::new(source, data)],
        )
        .await
    }

    pub(crate) async fn add_cursor_trace_response_chunks(
        &self,
        request_id: &str,
        chunks: &[BufferedCursorTraceChunk],
    ) -> Result<()> {
        if chunks.is_empty() {
            return Ok(());
        }
        let response_bytes = chunks.iter().map(|chunk| chunk.data.len()).sum::<usize>();
        let _write = self.writes.lock().await;
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let recorded_trace_bytes: Option<i64> = sqlx::query_scalar(
            "SELECT response_recorded_bytes FROM cursor_run_traces WHERE request_id = ?",
        )
        .bind(request_id)
        .fetch_optional(&mut *tx)
        .await?;
        let mut data = Vec::with_capacity(response_bytes.min(MAX_RESPONSE_BYTES_PER_TRACE));
        for chunk in chunks {
            let remaining = MAX_RESPONSE_BYTES_PER_TRACE
                .saturating_sub(recorded_trace_bytes.unwrap_or_default().max(0) as usize);
            if data.len() >= remaining {
                break;
            }
            data.extend_from_slice(&chunk.data[..chunk.data.len().min(remaining - data.len())]);
        }
        let recorded_bytes = data.len();
        if recorded_bytes > 0 {
            let metadata_json = serde_json::to_string(&serde_json::json!({
                "byte_count": response_bytes,
                "recorded_byte_count": recorded_bytes,
                "chunk_count": chunks.len(),
                "truncated": recorded_bytes < response_bytes,
            }))?;
            let blob_id = BlobId::digest(&data);
            Self::put_blob_tx(&mut tx, &blob_id, &data, &[]).await?;
            Self::link_cursor_trace_artifact_tx(
                &mut tx,
                request_id,
                "run_sse_chunk",
                &chunks[0].source,
                &blob_id,
                &metadata_json,
            )
            .await?;
        }
        sqlx::query(
            "UPDATE cursor_run_traces
             SET response_bytes = response_bytes + ?,
                 response_event_count = response_event_count + ?,
                 response_recorded_bytes = response_recorded_bytes + ?,
                 first_response_at_ms = COALESCE(first_response_at_ms, ?)
             WHERE request_id = ?",
        )
        .bind(as_i64(response_bytes))
        .bind(chunks.len() as i64)
        .bind(as_i64(recorded_bytes))
        .bind(now_ms())
        .bind(request_id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn finish_cursor_trace(&self, request_id: &str, error: Option<&str>) -> Result<()> {
        let _write = self.writes.lock().await;
        sqlx::query(
            "UPDATE cursor_run_traces
             SET status = ?, finished_at_ms = ?, error_message = ?
             WHERE request_id = ?",
        )
        .bind(if error.is_some() {
            "error"
        } else {
            "completed"
        })
        .bind(now_ms())
        .bind(error)
        .bind(request_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn cursor_trace(&self, request_id: &str) -> Result<Option<CursorRunTraceSummary>> {
        sqlx::query("SELECT * FROM cursor_run_traces WHERE request_id = ?")
            .bind(request_id)
            .fetch_optional(&self.pool)
            .await?
            .map(trace_from_row)
            .transpose()
    }

    pub async fn official_cursor_traces(&self, limit: i64) -> Result<Vec<CursorRunTraceSummary>> {
        let rows = sqlx::query(
            "SELECT * FROM cursor_run_traces
             WHERE route = 'cursor_official'
             ORDER BY received_at_ms DESC LIMIT ?",
        )
        .bind(limit.clamp(1, 500))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(trace_from_row).collect()
    }

    pub async fn cursor_trace_artifacts(
        &self,
        request_id: &str,
    ) -> Result<Vec<CursorRunTraceArtifact>> {
        let rows = sqlx::query(
            "SELECT a.seq, a.artifact_type, a.source, a.metadata_json,
                    a.created_at_ms, b.data
             FROM cursor_run_trace_artifacts a
             JOIN blobs b ON b.blob_id = a.blob_id
             WHERE a.request_id = ? ORDER BY a.seq",
        )
        .bind(request_id)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(CursorRunTraceArtifact {
                    seq: row.try_get("seq")?,
                    artifact_type: row.try_get("artifact_type")?,
                    source: row.try_get("source")?,
                    metadata: serde_json::from_str(row.try_get("metadata_json")?)?,
                    created_at_ms: row.try_get("created_at_ms")?,
                    data: row.try_get("data")?,
                })
            })
            .collect()
    }
}

fn trace_from_row(row: sqlx::sqlite::SqliteRow) -> Result<CursorRunTraceSummary> {
    Ok(CursorRunTraceSummary {
        request_id: row.try_get("request_id")?,
        conversation_id: row.try_get("conversation_id")?,
        route: row.try_get("route")?,
        model_id: row.try_get("model_id")?,
        status: row.try_get("status")?,
        request_bytes: row.try_get("request_bytes")?,
        response_bytes: row.try_get("response_bytes")?,
        response_event_count: row.try_get("response_event_count")?,
        http_status: row.try_get("http_status")?,
        received_at_ms: row.try_get("received_at_ms")?,
        first_response_at_ms: row.try_get("first_response_at_ms")?,
        finished_at_ms: row.try_get("finished_at_ms")?,
        error_message: row.try_get("error_message")?,
    })
}

fn as_i64(value: usize) -> i64 {
    value.min(i64::MAX as usize) as i64
}

fn recorded_metadata(
    metadata: &serde_json::Value,
    original_bytes: usize,
    recorded_bytes: usize,
) -> serde_json::Value {
    let mut metadata = metadata.clone();
    if let Some(object) = metadata.as_object_mut() {
        object.insert("byte_count".into(), original_bytes.into());
        object.insert("recorded_byte_count".into(), recorded_bytes.into());
        object.insert("truncated".into(), (recorded_bytes < original_bytes).into());
    }
    metadata
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn detailed_store() -> (tempfile::TempDir, Store) {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
        store.set_detailed_logging(true).await.unwrap();
        (directory, store)
    }

    async fn trace(store: &Store, request_id: &str) {
        assert!(store
            .start_cursor_trace_if_detailed(request_id, None, "local_byok", Some("model"))
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn bidi_requests_record_summary_without_the_raw_body() {
        let (_directory, store) = detailed_store().await;
        trace(&store, "bidi-summary").await;
        let body = vec![b'x'; 128 * 1024];

        store
            .append_cursor_trace_request(
                "bidi-summary",
                "bidi_request",
                "cursor_client",
                &body,
                &serde_json::json!({"append_seqno": 1}),
            )
            .await
            .unwrap();

        let artifacts = store.cursor_trace_artifacts("bidi-summary").await.unwrap();
        assert_eq!(artifacts.len(), 1);
        assert!(artifacts[0].data.is_empty());
        assert_eq!(artifacts[0].metadata["byte_count"], body.len());
        assert_eq!(artifacts[0].metadata["truncated"], true);
        let summary = store.cursor_trace("bidi-summary").await.unwrap().unwrap();
        assert_eq!(summary.request_bytes, body.len() as i64);
    }

    #[tokio::test]
    async fn response_chunks_are_coalesced_and_limited_per_trace() {
        let (_directory, store) = detailed_store().await;
        trace(&store, "coalesced-trace").await;
        let chunks = (0..5)
            .map(|_| BufferedCursorTraceChunk::new("byok_server", &vec![b'a'; 1024 * 1024]))
            .collect::<Vec<_>>();

        store
            .add_cursor_trace_response_chunks("coalesced-trace", &chunks)
            .await
            .unwrap();

        let artifacts = store
            .cursor_trace_artifacts("coalesced-trace")
            .await
            .unwrap();
        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].data.len(), MAX_RESPONSE_BYTES_PER_TRACE);
        assert_eq!(artifacts[0].metadata["truncated"], true);
        let summary = store
            .cursor_trace("coalesced-trace")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(summary.response_bytes, 5 * 1024 * 1024);
        assert_eq!(summary.response_event_count, 5);
    }

    #[tokio::test]
    async fn pruning_removes_expired_artifacts_but_keeps_the_trace_summary() {
        let (_directory, store) = detailed_store().await;
        trace(&store, "expired-trace").await;
        store
            .append_cursor_trace_artifact(
                "expired-trace",
                "history_projection",
                "byok_server",
                b"payload",
                &serde_json::json!({}),
            )
            .await
            .unwrap();
        sqlx::query("UPDATE cursor_run_traces SET received_at_ms = ? WHERE request_id = ?")
            .bind(now_ms() - 8 * 24 * 60 * 60 * 1000)
            .bind("expired-trace")
            .execute(store.pool())
            .await
            .unwrap();

        store.prune_detail_storage().await.unwrap();

        let trace = store.cursor_trace("expired-trace").await.unwrap().unwrap();
        assert_eq!(trace.status, "error");
        assert!(store
            .cursor_trace_artifacts("expired-trace")
            .await
            .unwrap()
            .is_empty());
        let blobs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM blobs")
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(blobs, 0);
    }
}
