CREATE TABLE IF NOT EXISTS analyses (
 id uuid PRIMARY KEY,
 sport text NOT NULL,
 movement text NOT NULL,
 object_key text NOT NULL UNIQUE,
 status text NOT NULL DEFAULT 'uploading' CHECK (status IN ('uploading','queued','completed','failed')),
 result jsonb,
 created_at timestamptz NOT NULL DEFAULT now(),
 updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS outbox (
 id bigserial PRIMARY KEY,
 analysis_id uuid NOT NULL REFERENCES analyses(id),
 payload jsonb NOT NULL,
 published_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(id) WHERE published_at IS NULL;
