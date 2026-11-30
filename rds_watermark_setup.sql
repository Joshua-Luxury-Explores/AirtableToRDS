CREATE TABLE IF NOT EXISTS public.etl_sync_state (
    table_name TEXT PRIMARY KEY,
    last_loaded_at TIMESTAMPTZ NOT NULL
);

GRANT SELECT, INSERT, UPDATE ON public.etl_sync_state TO glue_user;

INSERT INTO public.etl_sync_state (table_name, last_loaded_at) VALUES
    ('scrapped_hotels', '2026-09-21T00:00:00+00:00'),
    ('room_category', '2026-09-21T00:00:00+00:00')
ON CONFLICT (table_name) DO UPDATE SET last_loaded_at = EXCLUDED.last_loaded_at;

-- Hotels/rooms written by each sync run (the app creates this itself if it has CREATE rights).
CREATE TABLE IF NOT EXISTS public.etl_synced_records (
    id BIGSERIAL PRIMARY KEY,
    run_id TEXT NOT NULL,
    synced_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_table TEXT NOT NULL,
    rds_table TEXT NOT NULL,
    action TEXT NOT NULL,          -- insert | update | photos
    status TEXT NOT NULL DEFAULT 'ok', -- ok | partial (written, some images failed) | failed (not written)
    error TEXT,
    rds_id TEXT,                   -- lexis_hotels.unique_row_id / lexis_rooms.id (NULL for new rooms)
    airtable_record_id TEXT,
    amadeus_code TEXT,
    hotel_name TEXT,
    room_name TEXT
);
ALTER TABLE public.etl_synced_records ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'ok';
ALTER TABLE public.etl_synced_records ADD COLUMN IF NOT EXISTS error TEXT;
CREATE INDEX IF NOT EXISTS etl_synced_records_run_idx ON public.etl_synced_records (run_id);

GRANT SELECT, INSERT ON public.etl_synced_records TO glue_user;
GRANT USAGE ON SEQUENCE public.etl_synced_records_id_seq TO glue_user;
