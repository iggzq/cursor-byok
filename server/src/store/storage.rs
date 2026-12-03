//! Row accounting and cleanup for disposable observability data.

use serde::{Deserialize, Serialize};

use crate::Result;

use super::{now_ms, Store};

pub const DETAIL_RETENTION_DAYS: i64 = 7;
const STALE_RUNNING_TRACE_MS: i64 = 24 * 60 * 60 * 1000;

#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct StatisticsStorage {
    pub call_count: i64,
    pub trace_count: i64,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum StatisticsStorageScope {
    #[default]
    Details,
    All,
}

impl Store {
    pub async fn statistics_storage(&self) -> Result<StatisticsStorage> {
        let (call_count, trace_count) = sqlx::query_as::<_, (i64, i64)>(
            "SELECT (SELECT COUNT(*) FROM llm_calls), (SELECT COUNT(*) FROM cursor_run_traces)",
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(StatisticsStorage {
            call_count,
            trace_count,
        })
    }

    pub async fn clear_statistics_storage(&self) -> Result<StatisticsStorage> {
        let write = self.writes.lock().await;
        let mut transaction = self.pool.begin().await?;
        Self::clear_detail_storage_tx(&mut transaction).await?;
        transaction.commit().await?;
        drop(write);
        self.reclaim_free_pages().await?;
        self.statistics_storage().await
    }

    pub async fn clear_all_statistics_storage(&self) -> Result<StatisticsStorage> {
        let write = self.writes.lock().await;
        let mut transaction = self.pool.begin().await?;
        Self::clear_trace_artifacts_tx(&mut transaction).await?;
        sqlx::query("DELETE FROM llm_calls")
            .execute(&mut *transaction)
            .await?;
        sqlx::query("DELETE FROM cursor_run_traces")
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;
        drop(write);
        self.reclaim_free_pages().await?;
        self.statistics_storage().await
    }

    /// Keeps detailed payloads useful for recent debugging without letting the
    /// observability tables grow without bound. Call summaries and settings stay.
    pub async fn prune_detail_storage(&self) -> Result<()> {
        let now = now_ms();
        let cutoff = now.saturating_sub(DETAIL_RETENTION_DAYS * 24 * 60 * 60 * 1000);
        let stale_running_cutoff = now.saturating_sub(STALE_RUNNING_TRACE_MS);
        let write = self.writes.lock().await;
        let mut transaction = self.pool.begin().await?;
        sqlx::query(
            "DELETE FROM llm_call_requests
             WHERE call_id IN (SELECT call_id FROM llm_calls WHERE created_at_ms < ?)",
        )
        .bind(cutoff)
        .execute(&mut *transaction)
        .await?;
        sqlx::query(
            "DELETE FROM llm_call_response_chunks
             WHERE call_id IN (SELECT call_id FROM llm_calls WHERE created_at_ms < ?)",
        )
        .bind(cutoff)
        .execute(&mut *transaction)
        .await?;

        sqlx::query("CREATE TEMP TABLE IF NOT EXISTS prune_trace_ids(request_id TEXT PRIMARY KEY)")
            .execute(&mut *transaction)
            .await?;
        sqlx::query("DELETE FROM prune_trace_ids")
            .execute(&mut *transaction)
            .await?;
        sqlx::query(
            "INSERT OR IGNORE INTO prune_trace_ids(request_id)
             SELECT request_id FROM cursor_run_traces
             WHERE received_at_ms < ?
                OR (status = 'running' AND received_at_ms < ?)",
        )
        .bind(cutoff)
        .bind(stale_running_cutoff)
        .execute(&mut *transaction)
        .await?;
        sqlx::query("CREATE TEMP TABLE IF NOT EXISTS prune_blob_ids(blob_id BLOB PRIMARY KEY)")
            .execute(&mut *transaction)
            .await?;
        sqlx::query("DELETE FROM prune_blob_ids")
            .execute(&mut *transaction)
            .await?;
        sqlx::query(
            "INSERT OR IGNORE INTO prune_blob_ids(blob_id)
             SELECT a.blob_id FROM cursor_run_trace_artifacts a
             JOIN prune_trace_ids t ON t.request_id = a.request_id",
        )
        .execute(&mut *transaction)
        .await?;
        sqlx::query(
            "DELETE FROM cursor_run_trace_artifacts
             WHERE request_id IN (SELECT request_id FROM prune_trace_ids)",
        )
        .execute(&mut *transaction)
        .await?;
        sqlx::query(
            "UPDATE cursor_run_traces
             SET status = 'error',
                 error_message = COALESCE(error_message, 'stale trace'),
                 finished_at_ms = COALESCE(finished_at_ms, ?)
             WHERE status = 'running' AND received_at_ms < ?",
        )
        .bind(now)
        .bind(stale_running_cutoff)
        .execute(&mut *transaction)
        .await?;
        sqlx::query(
            "DELETE FROM blobs
             WHERE blob_id IN (SELECT blob_id FROM prune_blob_ids)
               AND NOT EXISTS (
                   SELECT 1 FROM cursor_run_trace_artifacts a WHERE a.blob_id = blobs.blob_id
               )
               AND NOT EXISTS (
                   SELECT 1 FROM blob_edges e
                   WHERE e.parent_blob_id = blobs.blob_id OR e.child_blob_id = blobs.blob_id
               )",
        )
        .execute(&mut *transaction)
        .await?;
        sqlx::query("DROP TABLE prune_blob_ids")
            .execute(&mut *transaction)
            .await?;
        sqlx::query("DROP TABLE prune_trace_ids")
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;
        drop(write);
        self.reclaim_free_pages().await
    }

    /// Incremental vacuum only has an effect after a one-time full VACUUM sets
    /// the database to auto_vacuum=INCREMENTAL. It is intentionally cheap here.
    pub async fn reclaim_free_pages(&self) -> Result<()> {
        let _write = self.writes.lock().await;
        sqlx::query("PRAGMA incremental_vacuum")
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn clear_detail_storage_tx(
        transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    ) -> Result<()> {
        sqlx::query("DELETE FROM llm_call_requests")
            .execute(&mut **transaction)
            .await?;
        sqlx::query("DELETE FROM llm_call_response_chunks")
            .execute(&mut **transaction)
            .await?;
        Self::clear_trace_artifacts_tx(transaction).await
    }

    async fn clear_trace_artifacts_tx(
        transaction: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    ) -> Result<()> {
        sqlx::query(
            "CREATE TEMP TABLE IF NOT EXISTS clear_statistics_blob_ids(
                blob_id BLOB PRIMARY KEY
             )",
        )
        .execute(&mut **transaction)
        .await?;
        sqlx::query("DELETE FROM clear_statistics_blob_ids")
            .execute(&mut **transaction)
            .await?;
        sqlx::query(
            "INSERT OR IGNORE INTO clear_statistics_blob_ids(blob_id)
             SELECT blob_id FROM cursor_run_trace_artifacts",
        )
        .execute(&mut **transaction)
        .await?;
        sqlx::query("DELETE FROM cursor_run_trace_artifacts")
            .execute(&mut **transaction)
            .await?;
        sqlx::query(
            "DELETE FROM blobs
             WHERE blob_id IN (SELECT blob_id FROM clear_statistics_blob_ids)
               AND NOT EXISTS (
                   SELECT 1 FROM cursor_run_trace_artifacts a WHERE a.blob_id = blobs.blob_id
               )
               AND NOT EXISTS (
                   SELECT 1 FROM blob_edges e
                   WHERE e.parent_blob_id = blobs.blob_id OR e.child_blob_id = blobs.blob_id
               )",
        )
        .execute(&mut **transaction)
        .await?;
        sqlx::query("DROP TABLE clear_statistics_blob_ids")
            .execute(&mut **transaction)
            .await?;
        Ok(())
    }
}
