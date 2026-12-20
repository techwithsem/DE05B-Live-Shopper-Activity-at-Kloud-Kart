-- every table the streaming job writes. the job runs this file on every start, so it only
-- creates what is missing and never drops or changes data.

-- one clean row per event. the key is event_id plus row_hash, a fingerprint of what the
-- event says: event_id alone is reused by later generator runs for different events.
CREATE TABLE IF NOT EXISTS events (
    event_id text NOT NULL,
    event_time timestamptz NOT NULL,
    event_type text NOT NULL CHECK (event_type IN ('view', 'add_to_cart', 'purchase')),
    category text NOT NULL,
    session_id text,
    customer_id text,
    product_id integer,
    quantity integer NOT NULL CHECK (quantity > 0),
    unit_price numeric(12, 2),
    device text,
    city text,
    ab_variant text,
    is_late boolean NOT NULL,
    row_hash text NOT NULL,
    source_file text NOT NULL,
    landed_at timestamptz NOT NULL,
    stream_name text NOT NULL,
    batch_id bigint NOT NULL,
    PRIMARY KEY (event_id, row_hash)
);

CREATE INDEX IF NOT EXISTS events_event_time_idx ON events (event_time);

-- nana's first scoreboard: one row per minute of event time and category. it only ever
-- moved by events that were new to the events table. retired in drill 2: the live
-- scoreboard is scoreboard_v3 (003_scoreboard_v3.sql); this table stays as the record.
CREATE TABLE IF NOT EXISTS scoreboard (
    event_minute timestamptz NOT NULL,
    category text NOT NULL,
    view_count bigint NOT NULL DEFAULT 0,
    cart_add_count bigint NOT NULL DEFAULT 0,
    purchase_count bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_minute, category)
);

-- rows that could not be trusted, kept with their exact text and the reason
CREATE TABLE IF NOT EXISTS quarantine (
    quarantine_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reason text NOT NULL,
    raw_line text NOT NULL,
    source_file text NOT NULL,
    landed_at timestamptz NOT NULL,
    event_id text,
    stream_name text NOT NULL,
    batch_id bigint NOT NULL,
    quarantined_at timestamptz NOT NULL DEFAULT now()
);

-- the batch claim: a micro-batch that spark hands over twice is applied once.
-- the stream name is part of the key because batch numbers restart with a new checkpoint.
CREATE TABLE IF NOT EXISTS processed_batches (
    stream_name text NOT NULL,
    batch_id bigint NOT NULL,
    line_count integer NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (stream_name, batch_id)
);

-- one row per file per stream: what happened to every line, and when it became queryable.
-- the check makes the database refuse any file whose lines do not add up.
CREATE TABLE IF NOT EXISTS processed_files (
    stream_name text NOT NULL,
    file_name text NOT NULL,
    batch_id bigint NOT NULL,
    landed_at timestamptz NOT NULL,
    committed_at timestamptz NOT NULL,
    line_count integer NOT NULL,
    header_count integer NOT NULL,
    written_count integer NOT NULL,
    duplicate_count integer NOT NULL,
    quarantined_count integer NOT NULL,
    PRIMARY KEY (stream_name, file_name),
    CHECK (line_count = header_count + written_count + duplicate_count + quarantined_count)
);

-- where a topic stream has read up to: the next offset to read in each partition, moved in
-- the same transaction as the batch that read up to it (adr 06). spark's checkpoint holds
-- the same position, but this copy outlives a checkpoint: a new stream can start exactly
-- where an old one stopped (RESUME_FROM), and the alert can measure a topic stream's lag.
CREATE TABLE IF NOT EXISTS topic_offsets (
    stream_name text NOT NULL,
    topic text NOT NULL,
    topic_partition integer NOT NULL,
    next_offset bigint NOT NULL CHECK (next_offset >= 0),
    batch_id bigint NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (stream_name, topic, topic_partition)
);
