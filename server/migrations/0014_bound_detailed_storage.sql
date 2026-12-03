-- Track how many trace response bytes are actually retained for detailed display.
ALTER TABLE cursor_run_traces
ADD COLUMN response_recorded_bytes INTEGER NOT NULL DEFAULT 0;
