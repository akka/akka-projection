-- Note: duplicated from akka-projection-grpc/ddl-scripts to be available on IT test classpath
CREATE TABLE IF NOT EXISTS event_journal(
  slice INT NOT NULL,
  entity_type VARCHAR(255) COLLATE "C" NOT NULL,
  persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
  seq_nr BIGINT NOT NULL,
  db_timestamp timestamp with time zone NOT NULL,

  event_ser_id INTEGER NOT NULL,
  event_ser_manifest VARCHAR(255) NOT NULL,
  event_payload BYTEA NOT NULL,

  deleted BOOLEAN DEFAULT FALSE NOT NULL,
  writer VARCHAR(255) NOT NULL,
  adapter_manifest VARCHAR(255),
  tags TEXT ARRAY,

  meta_ser_id INTEGER,
  meta_ser_manifest VARCHAR(255),
  meta_payload BYTEA,

  PRIMARY KEY(persistence_id, seq_nr)
);

-- `event_journal_slice_idx` is only needed if the slice based queries are used
CREATE INDEX IF NOT EXISTS event_journal_slice_idx ON event_journal(slice, entity_type, db_timestamp, seq_nr);

CREATE TABLE IF NOT EXISTS snapshot(
  slice INT NOT NULL,
  entity_type VARCHAR(255) COLLATE "C" NOT NULL,
  persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
  seq_nr BIGINT NOT NULL,
  write_timestamp BIGINT NOT NULL,
  ser_id INTEGER NOT NULL,
  ser_manifest VARCHAR(255) NOT NULL,
  snapshot BYTEA NOT NULL,
  meta_ser_id INTEGER,
  meta_ser_manifest VARCHAR(255),
  meta_payload BYTEA,

  PRIMARY KEY(persistence_id)
);

CREATE TABLE IF NOT EXISTS durable_state (
  slice INT NOT NULL,
  entity_type VARCHAR(255) COLLATE "C" NOT NULL,
  persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
  revision BIGINT NOT NULL,
  db_timestamp timestamp with time zone NOT NULL,

  state_ser_id INTEGER NOT NULL,
  state_ser_manifest VARCHAR(255),
  state_payload BYTEA NOT NULL,
  tags TEXT ARRAY,

  PRIMARY KEY(persistence_id)
);

-- `durable_state_slice_idx` is only needed if the slice based queries are used
CREATE INDEX IF NOT EXISTS durable_state_slice_idx ON durable_state(slice, entity_type, db_timestamp);

-- Primitive offset types are stored in this table.
-- If only timestamp based offsets are used this table is optional.
-- Configure akka.projection.r2dbc.offset-store.offset-table="" if the table is not created.
CREATE TABLE IF NOT EXISTS akka_projection_offset_store (
  projection_name VARCHAR(255) COLLATE "C" NOT NULL,
  projection_key VARCHAR(255) COLLATE "C" NOT NULL,
  current_offset VARCHAR(255) NOT NULL,
  manifest VARCHAR(32) NOT NULL,
  mergeable BOOLEAN NOT NULL,
  last_updated BIGINT NOT NULL,
  PRIMARY KEY(projection_name, projection_key)
);

-- Timestamp based offsets are stored in this table.
CREATE TABLE IF NOT EXISTS akka_projection_timestamp_offset_store (
  projection_name VARCHAR(255) COLLATE "C" NOT NULL,
  projection_key VARCHAR(255) COLLATE "C" NOT NULL,
  slice INT NOT NULL,
  persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
  seq_nr BIGINT NOT NULL,
  -- timestamp_offset is the db_timestamp of the original event
  timestamp_offset timestamp with time zone NOT NULL,
  -- timestamp_consumed is when the offset was stored
  -- the consumer lag is timestamp_consumed - timestamp_offset
  timestamp_consumed timestamp with time zone NOT NULL,
  PRIMARY KEY(slice, projection_name, timestamp_offset, persistence_id, seq_nr)
);

CREATE TABLE IF NOT EXISTS akka_projection_management (
  projection_name VARCHAR(255) COLLATE "C" NOT NULL,
  projection_key VARCHAR(255) COLLATE "C" NOT NULL,
  paused BOOLEAN NOT NULL,
  last_updated BIGINT NOT NULL,
  PRIMARY KEY(projection_name, projection_key)
);

-- For Replicated Event Sourcing over gRPC tests

CREATE TABLE IF NOT EXISTS event_journal_DCA(
    slice INT NOT NULL,
    entity_type VARCHAR(255) COLLATE "C" NOT NULL,
    persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
    seq_nr BIGINT NOT NULL,
    db_timestamp timestamp with time zone NOT NULL,

    event_ser_id INTEGER NOT NULL,
    event_ser_manifest VARCHAR(255) NOT NULL,
    event_payload BYTEA NOT NULL,

    deleted BOOLEAN DEFAULT FALSE NOT NULL,
    writer VARCHAR(255) NOT NULL,
    adapter_manifest VARCHAR(255),
    tags TEXT ARRAY,

    meta_ser_id INTEGER,
    meta_ser_manifest VARCHAR(255),
    meta_payload BYTEA,

    PRIMARY KEY(persistence_id, seq_nr)
    );
CREATE INDEX IF NOT EXISTS event_journal_slice_DCA_idx ON event_journal_DCA(slice, entity_type, db_timestamp, seq_nr);

CREATE TABLE IF NOT EXISTS event_journal_DCB(
    slice INT NOT NULL,
    entity_type VARCHAR(255) COLLATE "C" NOT NULL,
    persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
    seq_nr BIGINT NOT NULL,
    db_timestamp timestamp with time zone NOT NULL,

    event_ser_id INTEGER NOT NULL,
    event_ser_manifest VARCHAR(255) NOT NULL,
    event_payload BYTEA NOT NULL,

    deleted BOOLEAN DEFAULT FALSE NOT NULL,
    writer VARCHAR(255) NOT NULL,
    adapter_manifest VARCHAR(255),
    tags TEXT ARRAY,

    meta_ser_id INTEGER,
    meta_ser_manifest VARCHAR(255),
    meta_payload BYTEA,

    PRIMARY KEY(persistence_id, seq_nr)
    );
CREATE INDEX IF NOT EXISTS event_journal_slice_DCB_idx ON event_journal_DCB(slice, entity_type, db_timestamp, seq_nr);

CREATE TABLE IF NOT EXISTS event_journal_DCC(
    slice INT NOT NULL,
    entity_type VARCHAR(255) COLLATE "C" NOT NULL,
    persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
    seq_nr BIGINT NOT NULL,
    db_timestamp timestamp with time zone NOT NULL,

    event_ser_id INTEGER NOT NULL,
    event_ser_manifest VARCHAR(255) NOT NULL,
    event_payload BYTEA NOT NULL,

    deleted BOOLEAN DEFAULT FALSE NOT NULL,
    writer VARCHAR(255) NOT NULL,
    adapter_manifest VARCHAR(255),
    tags TEXT ARRAY,

    meta_ser_id INTEGER,
    meta_ser_manifest VARCHAR(255),
    meta_payload BYTEA,

    PRIMARY KEY(persistence_id, seq_nr)
    );
CREATE INDEX IF NOT EXISTS event_journal_slice_DCC_idx ON event_journal_DCC(slice, entity_type, db_timestamp, seq_nr);

CREATE TABLE IF NOT EXISTS event_journal_DCD(
    slice INT NOT NULL,
    entity_type VARCHAR(255) COLLATE "C" NOT NULL,
    persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
    seq_nr BIGINT NOT NULL,
    db_timestamp timestamp with time zone NOT NULL,

    event_ser_id INTEGER NOT NULL,
    event_ser_manifest VARCHAR(255) NOT NULL,
    event_payload BYTEA NOT NULL,

    deleted BOOLEAN DEFAULT FALSE NOT NULL,
    writer VARCHAR(255) NOT NULL,
    adapter_manifest VARCHAR(255),
    tags TEXT ARRAY,

    meta_ser_id INTEGER,
    meta_ser_manifest VARCHAR(255),
    meta_payload BYTEA,

    PRIMARY KEY(persistence_id, seq_nr)
    );
CREATE INDEX IF NOT EXISTS event_journal_slice_DCD_idx ON event_journal_DCD(slice, entity_type, db_timestamp, seq_nr);

CREATE TABLE IF NOT EXISTS event_journal_DCE(
    slice INT NOT NULL,
    entity_type VARCHAR(255) COLLATE "C" NOT NULL,
    persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
    seq_nr BIGINT NOT NULL,
    db_timestamp timestamp with time zone NOT NULL,

    event_ser_id INTEGER NOT NULL,
    event_ser_manifest VARCHAR(255) NOT NULL,
    event_payload BYTEA NOT NULL,

    deleted BOOLEAN DEFAULT FALSE NOT NULL,
    writer VARCHAR(255) NOT NULL,
    adapter_manifest VARCHAR(255),
    tags TEXT ARRAY,

    meta_ser_id INTEGER,
    meta_ser_manifest VARCHAR(255),
    meta_payload BYTEA,

    PRIMARY KEY(persistence_id, seq_nr)
);
CREATE INDEX IF NOT EXISTS event_journal_slice_DCE_idx ON event_journal_DCE(slice, entity_type, db_timestamp, seq_nr);

CREATE TABLE IF NOT EXISTS event_journal_EdgeA(
    slice INT NOT NULL,
    entity_type VARCHAR(255) COLLATE "C" NOT NULL,
    persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
    seq_nr BIGINT NOT NULL,
    db_timestamp timestamp with time zone NOT NULL,

    event_ser_id INTEGER NOT NULL,
    event_ser_manifest VARCHAR(255) NOT NULL,
    event_payload BYTEA NOT NULL,

    deleted BOOLEAN DEFAULT FALSE NOT NULL,
    writer VARCHAR(255) NOT NULL,
    adapter_manifest VARCHAR(255),
    tags TEXT ARRAY,

    meta_ser_id INTEGER,
    meta_ser_manifest VARCHAR(255),
    meta_payload BYTEA,

    PRIMARY KEY(persistence_id, seq_nr)
    );
CREATE INDEX IF NOT EXISTS event_journal_slice_EdgeA_idx ON event_journal_EdgeA(slice, entity_type, db_timestamp, seq_nr);

CREATE TABLE IF NOT EXISTS akka_projection_timestamp_offset_store_DCA (
    projection_name VARCHAR(255) COLLATE "C" NOT NULL,
    projection_key VARCHAR(255) COLLATE "C" NOT NULL,
    slice INT NOT NULL,
    persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
    seq_nr BIGINT NOT NULL,
    -- timestamp_offset is the db_timestamp of the original event
    timestamp_offset timestamp with time zone NOT NULL,
    -- timestamp_consumed is when the offset was stored
    -- the consumer lag is timestamp_consumed - timestamp_offset
    timestamp_consumed timestamp with time zone NOT NULL,
    PRIMARY KEY(slice, projection_name, timestamp_offset, persistence_id, seq_nr)
);

CREATE TABLE IF NOT EXISTS akka_projection_timestamp_offset_store_DCB (
    projection_name VARCHAR(255) COLLATE "C" NOT NULL,
    projection_key VARCHAR(255) COLLATE "C" NOT NULL,
    slice INT NOT NULL,
    persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
    seq_nr BIGINT NOT NULL,
    -- timestamp_offset is the db_timestamp of the original event
    timestamp_offset timestamp with time zone NOT NULL,
    -- timestamp_consumed is when the offset was stored
    -- the consumer lag is timestamp_consumed - timestamp_offset
    timestamp_consumed timestamp with time zone NOT NULL,
    PRIMARY KEY(slice, projection_name, timestamp_offset, persistence_id, seq_nr)
);

CREATE TABLE IF NOT EXISTS akka_projection_timestamp_offset_store_DCC (
    projection_name VARCHAR(255) COLLATE "C" NOT NULL,
    projection_key VARCHAR(255) COLLATE "C" NOT NULL,
    slice INT NOT NULL,
    persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
    seq_nr BIGINT NOT NULL,
    -- timestamp_offset is the db_timestamp of the original event
    timestamp_offset timestamp with time zone NOT NULL,
    -- timestamp_consumed is when the offset was stored
    -- the consumer lag is timestamp_consumed - timestamp_offset
    timestamp_consumed timestamp with time zone NOT NULL,
    PRIMARY KEY(slice, projection_name, timestamp_offset, persistence_id, seq_nr)
);

CREATE TABLE IF NOT EXISTS akka_projection_timestamp_offset_store_DCD (
    projection_name VARCHAR(255) COLLATE "C" NOT NULL,
    projection_key VARCHAR(255) COLLATE "C" NOT NULL,
    slice INT NOT NULL,
    persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
    seq_nr BIGINT NOT NULL,
    -- timestamp_offset is the db_timestamp of the original event
    timestamp_offset timestamp with time zone NOT NULL,
    -- timestamp_consumed is when the offset was stored
    -- the consumer lag is timestamp_consumed - timestamp_offset
    timestamp_consumed timestamp with time zone NOT NULL,
    PRIMARY KEY(slice, projection_name, timestamp_offset, persistence_id, seq_nr)
);

CREATE TABLE IF NOT EXISTS akka_projection_timestamp_offset_store_DCE (
    projection_name VARCHAR(255) COLLATE "C" NOT NULL,
    projection_key VARCHAR(255) COLLATE "C" NOT NULL,
    slice INT NOT NULL,
    persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
    seq_nr BIGINT NOT NULL,
    -- timestamp_offset is the db_timestamp of the original event
    timestamp_offset timestamp with time zone NOT NULL,
    -- timestamp_consumed is when the offset was stored
    -- the consumer lag is timestamp_consumed - timestamp_offset
    timestamp_consumed timestamp with time zone NOT NULL,
    PRIMARY KEY(slice, projection_name, timestamp_offset, persistence_id, seq_nr)
);


CREATE TABLE IF NOT EXISTS akka_projection_timestamp_offset_store_EdgeA (
    projection_name VARCHAR(255) COLLATE "C" NOT NULL,
    projection_key VARCHAR(255) COLLATE "C" NOT NULL,
    slice INT NOT NULL,
    persistence_id VARCHAR(255) COLLATE "C" NOT NULL,
    seq_nr BIGINT NOT NULL,
    -- timestamp_offset is the db_timestamp of the original event
    timestamp_offset timestamp with time zone NOT NULL,
    -- timestamp_consumed is when the offset was stored
    -- the consumer lag is timestamp_consumed - timestamp_offset
    timestamp_consumed timestamp with time zone NOT NULL,
    PRIMARY KEY(slice, projection_name, timestamp_offset, persistence_id, seq_nr)
);
