//! Provides aggregate data for the control API.
//! Efficient database aggregates for the desktop overview.

use std::collections::BTreeMap;

use chrono::Utc;
use sqlx::Row;

use crate::{
    model::{Overview, OverviewMetrics, TokenUsageBucket, TokenUsageGranularity},
    Result,
};

use super::Store;

const OVERVIEW_DAYS: u64 = 365;
/// Bar budget for a range-derived series: one bar per day for a full year,
/// plus the two partial days holding the range ends. A longer range is drawn
/// with wider buckets instead of dropping its oldest bars, so the chart always
/// covers the whole selected range.
const MAX_RANGE_BARS: i64 = OVERVIEW_DAYS as i64 + 2;
/// Bar budget for an explicitly requested `bucket_ms`. If the requested width
/// would exceed it, the width is widened instead of dropping the range start.
const MAX_EXPLICIT_BARS: i64 = 1440;
/// Ranges longer than this switch from hour bars to day bars.
const HOUR_BUCKET_MAX_HOURS: i64 = 60;
const MINUTE_MS: i64 = 60_000;
const HOUR_MS: i64 = 60 * MINUTE_MS;
const DAY_MS: i64 = 24 * HOUR_MS;

/// Which fact table an overview aggregate reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OverviewTable {
    /// This machine's own call log.
    Local,
    /// Call records pushed by member machines.
    Collected,
}

impl OverviewTable {
    fn name(self) -> &'static str {
        match self {
            Self::Local => "llm_calls",
            Self::Collected => "overview_collected_calls",
        }
    }

    /// Every machine computes the same stable model key, while the local table
    /// still filters on the locally derived model hash.
    fn model_column(self) -> &'static str {
        match self {
            Self::Local => "model_hash",
            Self::Collected => "model_key",
        }
    }
}

impl Store {
    pub async fn overview(
        &self,
        start_ms: Option<i64>,
        end_ms: Option<i64>,
        model_hashes: Option<&str>,
        bucket_ms: Option<i64>,
    ) -> Result<Overview> {
        let mut overview = self
            .aggregate(
                OverviewTable::Local,
                start_ms,
                end_ms,
                model_hashes,
                bucket_ms,
            )
            .await?;
        overview.device_count = 0;
        Ok(overview)
    }

    /// Aggregate over call records pushed by member machines.
    pub async fn collected_overview(
        &self,
        start_ms: Option<i64>,
        end_ms: Option<i64>,
        model_keys: Option<&str>,
        bucket_ms: Option<i64>,
    ) -> Result<Overview> {
        let mut overview = self
            .aggregate(
                OverviewTable::Collected,
                start_ms,
                end_ms,
                model_keys,
                bucket_ms,
            )
            .await?;
        overview.device_count = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM overview_sources WHERE call_count > 0",
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(overview)
    }

    /// Model filter options present in the collected aggregates.
    pub async fn collected_overview_models(
        &self,
    ) -> Result<Vec<crate::model::OverviewModelOption>> {
        let rows = sqlx::query(
            "SELECT model_key, MAX(display_name) AS display_name
             FROM overview_collected_calls
             GROUP BY model_key
             ORDER BY display_name",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                Ok(crate::model::OverviewModelOption {
                    key: row.try_get("model_key")?,
                    label: row.try_get("display_name")?,
                })
            })
            .collect()
    }

    async fn aggregate(
        &self,
        table: OverviewTable,
        start_ms: Option<i64>,
        end_ms: Option<i64>,
        models: Option<&str>,
        bucket_ms: Option<i64>,
    ) -> Result<Overview> {
        let table_name = table.name();
        let model_column = table.model_column();
        let call_row = sqlx::query(&format!(
            "SELECT
                COUNT(*) AS llm_calls,
                COALESCE(SUM(status = 'completed'), 0) AS successful_calls,
                COALESCE(SUM(status != 'completed'), 0) AS failed_calls
             FROM {table_name}
             WHERE status != 'running'
               AND (? IS NULL OR created_at_ms >= ?)
               AND (? IS NULL OR created_at_ms < ?)
               AND (? IS NULL OR {model_column} IN (SELECT value FROM json_each(?)))"
        ))
        .bind(start_ms)
        .bind(start_ms)
        .bind(end_ms)
        .bind(end_ms)
        .bind(models)
        .bind(models)
        .fetch_one(&self.pool)
        .await?;
        let token_row = sqlx::query(&format!(
            "SELECT
                COALESCE(SUM({fresh_input}), 0) AS input_tokens,
                COALESCE(SUM(COALESCE(cache_read_tokens, 0)), 0) AS cache_read_tokens,
                COALESCE(SUM(COALESCE(cache_write_tokens, 0)), 0) AS cache_write_tokens,
                COALESCE(SUM(COALESCE(output_tokens, 0)), 0) AS output_tokens
             FROM {table_name}
             WHERE (? IS NULL OR created_at_ms >= ?)
               AND (? IS NULL OR created_at_ms < ?)
               AND (? IS NULL OR {model_column} IN (SELECT value FROM json_each(?)))",
            fresh_input = fresh_input_sql(),
        ))
        .bind(start_ms)
        .bind(start_ms)
        .bind(end_ms)
        .bind(end_ms)
        .bind(models)
        .bind(models)
        .fetch_one(&self.pool)
        .await?;

        let input_tokens = non_negative(token_row.try_get("input_tokens")?);
        let cache_read_tokens = non_negative(token_row.try_get("cache_read_tokens")?);
        let cache_write_tokens = non_negative(token_row.try_get("cache_write_tokens")?);
        let output_tokens = non_negative(token_row.try_get("output_tokens")?);
        let prompt_tokens = saturating_sum(&[input_tokens, cache_read_tokens, cache_write_tokens]);
        let metrics = OverviewMetrics {
            llm_calls: call_row.try_get("llm_calls")?,
            successful_calls: call_row.try_get("successful_calls")?,
            failed_calls: call_row.try_get("failed_calls")?,
            token_usage: prompt_tokens.saturating_add(output_tokens),
            prompt_tokens,
            input_tokens,
            cache_read_tokens,
            cache_write_tokens,
            output_tokens,
        };

        let (token_usage_granularity, bucket_ms, series_start_ms, bucket_count) =
            token_usage_buckets(start_ms, end_ms, bucket_ms);
        let rows = sqlx::query(&format!(
            "SELECT
                (created_at_ms / {bucket_ms}) * {bucket_ms} AS bucket_start_ms,
                COALESCE(SUM({fresh_input}), 0) AS input_tokens,
                COALESCE(SUM(COALESCE(cache_read_tokens, 0)), 0) AS cache_read_tokens,
                COALESCE(SUM(COALESCE(cache_write_tokens, 0)), 0) AS cache_write_tokens,
                COALESCE(SUM(COALESCE(output_tokens, 0)), 0) AS output_tokens
             FROM {table_name}
             WHERE created_at_ms >= ?
               AND (? IS NULL OR created_at_ms < ?)
               AND (? IS NULL OR {model_column} IN (SELECT value FROM json_each(?)))
             GROUP BY bucket_start_ms
             ORDER BY bucket_start_ms",
            fresh_input = fresh_input_sql(),
        ))
        .bind(start_ms.unwrap_or(series_start_ms).max(series_start_ms))
        .bind(end_ms)
        .bind(end_ms)
        .bind(models)
        .bind(models)
        .fetch_all(&self.pool)
        .await?;
        let mut recorded = rows
            .into_iter()
            .map(|row| {
                let bucket_start_ms: i64 = row.try_get("bucket_start_ms")?;
                Ok((
                    bucket_start_ms,
                    TokenUsageBucket {
                        bucket_start_ms,
                        input_tokens: non_negative(row.try_get("input_tokens")?),
                        cache_read_tokens: non_negative(row.try_get("cache_read_tokens")?),
                        cache_write_tokens: non_negative(row.try_get("cache_write_tokens")?),
                        output_tokens: non_negative(row.try_get("output_tokens")?),
                    },
                ))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let token_usage_series = (0..bucket_count)
            .map(|offset| series_start_ms.saturating_add(offset.saturating_mul(bucket_ms)))
            .map(|bucket_start_ms| {
                recorded
                    .remove(&bucket_start_ms)
                    .unwrap_or(TokenUsageBucket {
                        bucket_start_ms,
                        ..TokenUsageBucket::default()
                    })
            })
            .collect();

        Ok(Overview {
            metrics,
            token_usage_granularity,
            token_usage_series,
            device_count: 0,
            cursor_history: None,
            local_agent_history: None,
        })
    }
}

/// Chooses the bucket layout for a selected range.
///
/// The range itself is never shortened: when a range would need more bars than
/// the budget allows, whole buckets are widened instead, so the first bar
/// always covers the start of the range. An explicitly requested bucket size is
/// used when it fits the budget and widened in whole multiples when it does not.
fn token_usage_buckets(
    start_ms: Option<i64>,
    end_ms: Option<i64>,
    requested_bucket_ms: Option<i64>,
) -> (TokenUsageGranularity, i64, i64, i64) {
    let (Some(start_ms), Some(end_ms)) = (start_ms, end_ms) else {
        let today_start_ms = Utc::now()
            .date_naive()
            .and_hms_opt(0, 0, 0)
            .map(|value| value.and_utc().timestamp_millis())
            .unwrap_or(0);
        let series_start_ms = today_start_ms.saturating_sub(
            i64::try_from(OVERVIEW_DAYS - 1)
                .unwrap_or(0)
                .saturating_mul(DAY_MS),
        );
        return (
            TokenUsageGranularity::Day,
            DAY_MS,
            series_start_ms,
            i64::try_from(OVERVIEW_DAYS).unwrap_or(0),
        );
    };

    let duration_ms = end_ms.saturating_sub(start_ms).max(1);
    let first_bar_ms = |bucket_ms: i64| start_ms.div_euclid(bucket_ms) * bucket_ms;
    let last_bar_ms = |bucket_ms: i64| end_ms.saturating_sub(1).div_euclid(bucket_ms) * bucket_ms;
    let bar_count = |bucket_ms: i64| {
        (last_bar_ms(bucket_ms) - first_bar_ms(bucket_ms)).div_euclid(bucket_ms) + 1
    };
    let granularity_for = |bucket_ms: i64| {
        if bucket_ms < HOUR_MS {
            TokenUsageGranularity::Minute
        } else if bucket_ms < DAY_MS {
            TokenUsageGranularity::Hour
        } else {
            TokenUsageGranularity::Day
        }
    };

    if let Some(bucket_ms) = requested_bucket_ms.filter(|bucket_ms| *bucket_ms >= MINUTE_MS) {
        let requested_bars = bar_count(bucket_ms);
        let multiplier = if requested_bars > MAX_EXPLICIT_BARS {
            (requested_bars + MAX_EXPLICIT_BARS - 1) / MAX_EXPLICIT_BARS
        } else {
            1
        };
        let bucket_ms = bucket_ms.saturating_mul(multiplier);
        let bucket_count = bar_count(bucket_ms).max(1);
        return (
            granularity_for(bucket_ms),
            bucket_ms,
            first_bar_ms(bucket_ms),
            bucket_count,
        );
    }

    let base_bucket_ms = if duration_ms <= HOUR_MS {
        MINUTE_MS
    } else if duration_ms <= HOUR_BUCKET_MAX_HOURS * HOUR_MS {
        HOUR_MS
    } else {
        DAY_MS
    };
    let base_bars = bar_count(base_bucket_ms);
    let multiplier = if base_bars > MAX_RANGE_BARS {
        (base_bars + MAX_RANGE_BARS - 1) / MAX_RANGE_BARS
    } else {
        1
    };
    let bucket_ms = base_bucket_ms.saturating_mul(multiplier);
    let bucket_count = bar_count(bucket_ms);
    (
        granularity_for(bucket_ms),
        bucket_ms,
        first_bar_ms(bucket_ms),
        bucket_count,
    )
}

fn fresh_input_sql() -> &'static str {
    "CASE
        WHEN request_type IN ('anthropic', 'cursor-history', 'local-agent-history')
            THEN MAX(0, COALESCE(input_tokens, 0))
        ELSE MAX(0, COALESCE(input_tokens, 0)
            - COALESCE(cache_read_tokens, 0)
            - COALESCE(cache_write_tokens, 0))
     END"
}

fn non_negative(value: i64) -> i64 {
    value.max(0)
}

fn saturating_sum(values: &[i64]) -> i64 {
    values
        .iter()
        .fold(0_i64, |total, value| total.saturating_add(*value))
}

#[cfg(test)]
mod tests {
    use super::*;

    const INSTANT_MS: i64 = 1_700_000_000_000;

    #[test]
    fn a_year_long_range_keeps_every_day_bar() {
        let end_ms = INSTANT_MS + 300 * DAY_MS;
        let (granularity, bucket_ms, series_start_ms, bucket_count) =
            token_usage_buckets(Some(INSTANT_MS), Some(end_ms), None);
        assert_eq!(granularity, TokenUsageGranularity::Day);
        assert_eq!(bucket_ms, DAY_MS);
        // The series starts on the first calendar day of the range instead of
        // being trimmed to the newest 60 buckets.
        assert_eq!(series_start_ms, INSTANT_MS.div_euclid(DAY_MS) * DAY_MS);
        // 300 full days plus the two partial days holding the range ends.
        assert_eq!(bucket_count, 301);
        assert!(series_start_ms + bucket_count * DAY_MS >= end_ms);
    }

    #[test]
    fn ranges_longer_than_a_year_widen_the_bars_instead_of_truncating() {
        let end_ms = INSTANT_MS + 1095 * DAY_MS;
        let (granularity, bucket_ms, series_start_ms, bucket_count) =
            token_usage_buckets(Some(INSTANT_MS), Some(end_ms), None);
        assert_eq!(granularity, TokenUsageGranularity::Day);
        assert_eq!(bucket_ms, 3 * DAY_MS);
        assert!(series_start_ms <= INSTANT_MS);
        assert!(series_start_ms + bucket_count * bucket_ms >= end_ms);
        assert!(bucket_count <= MAX_RANGE_BARS + 1);
    }

    #[test]
    fn short_ranges_keep_finer_buckets() {
        assert_eq!(
            token_usage_buckets(Some(INSTANT_MS), Some(INSTANT_MS + HOUR_MS), None).1,
            MINUTE_MS
        );
        assert_eq!(
            token_usage_buckets(Some(INSTANT_MS), Some(INSTANT_MS + 2 * HOUR_MS), None).1,
            HOUR_MS
        );
        assert_eq!(
            token_usage_buckets(Some(INSTANT_MS), Some(INSTANT_MS + 61 * HOUR_MS), None).1,
            DAY_MS
        );
    }

    #[test]
    fn an_explicit_bucket_size_is_widened_to_cover_a_long_range() {
        let end_ms = INSTANT_MS + 10 * DAY_MS;
        let (_, bucket_ms, series_start_ms, bucket_count) =
            token_usage_buckets(Some(INSTANT_MS), Some(end_ms), Some(MINUTE_MS));
        assert!(bucket_ms > MINUTE_MS);
        assert!(series_start_ms <= INSTANT_MS);
        assert!(series_start_ms + bucket_count * bucket_ms >= end_ms);
        assert!(bucket_count <= MAX_EXPLICIT_BARS + 1);
    }

    #[test]
    fn an_explicit_bucket_size_is_honoured_when_it_fits() {
        let (_, bucket_ms, series_start_ms, bucket_count) = token_usage_buckets(
            Some(INSTANT_MS),
            Some(INSTANT_MS + 10 * DAY_MS),
            Some(DAY_MS),
        );
        assert_eq!(bucket_ms, DAY_MS);
        assert_eq!(series_start_ms, INSTANT_MS.div_euclid(DAY_MS) * DAY_MS);
        assert_eq!(bucket_count, 11);
    }

    #[test]
    fn a_three_year_range_with_explicit_day_buckets_keeps_its_start() {
        let end_ms = INSTANT_MS + 1096 * DAY_MS;
        let (_, bucket_ms, series_start_ms, bucket_count) =
            token_usage_buckets(Some(INSTANT_MS), Some(end_ms), Some(DAY_MS));
        assert_eq!(bucket_ms, DAY_MS);
        assert!(series_start_ms <= INSTANT_MS);
        assert!(series_start_ms + bucket_count * bucket_ms >= end_ms);
        assert!(bucket_count > 1_000);
    }
}
