CREATE EXTENSION vector VERSION '1.0.0';

-- Fixture-specific application ordering, not a claim that Mesh already maintains a CDC log.
CREATE TABLE gate (
  only_row boolean PRIMARY KEY CHECK (only_row),
  phase smallint NOT NULL CHECK (phase BETWEEN 1 AND 3),
  high smallint NOT NULL CHECK (high BETWEEN 0 AND 10)
);
INSERT INTO gate VALUES (true, 1, 0);
CREATE TABLE tracks (
  task smallint PRIMARY KEY,
  version smallint NOT NULL,
  status text NOT NULL CHECK (status IN ('active','retired')),
  fields jsonb NOT NULL,
  embedding vector(1536) NOT NULL,
  CHECK (fields->>'trackId' = 'track-' || task)
);
CREATE UNIQUE INDEX track_id ON tracks ((fields->>'trackId'));
CREATE TABLE changes (
  n smallint PRIMARY KEY,
  task smallint NOT NULL,
  version smallint NOT NULL,
  fields jsonb,
  embedding vector(1536),
  CHECK ((fields IS NULL) = (embedding IS NULL)),
  UNIQUE (task, version)
);
CREATE TABLE recovered (
  n smallint PRIMARY KEY REFERENCES changes,
  journal bytea NOT NULL UNIQUE,
  response bytea NOT NULL UNIQUE,
  event bytea NOT NULL,
  token bytea NOT NULL CHECK (octet_length(token) = 88)
);

-- Only the synthetic importer can write while phase 2 blocks the old writer.
CREATE FUNCTION apply_fixture(p int, seq int, slot int, rev int, data jsonb, vec vector)
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  UPDATE gate SET high = seq WHERE phase = p AND high = seq - 1;
  IF NOT FOUND THEN RAISE EXCEPTION 'gate or prefix'; END IF;
  IF COALESCE((SELECT CASE WHEN status = 'retired' THEN -1 ELSE version END
               FROM tracks WHERE task = slot), 0) <> rev - 1 THEN
    RAISE EXCEPTION 'task revision or retirement';
  END IF;
  IF data IS NULL THEN
    UPDATE tracks SET status = 'retired', version = rev WHERE task = slot;
    IF NOT FOUND THEN RAISE EXCEPTION 'missing active row'; END IF;
  ELSE
    INSERT INTO tracks VALUES (slot, rev, 'active', data, vec)
    ON CONFLICT (task) DO UPDATE SET version = rev, fields = data, embedding = vec;
  END IF;
  INSERT INTO changes VALUES (seq, slot, rev, data, vec);
END
$$;
