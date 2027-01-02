-- Isolated negative control. A lease predicate alone does not couple a
-- committed watermark to an in-flight INSERT with an older statement snapshot.
CREATE TABLE counter_lease(epoch int, expires timestamptz);
INSERT INTO counter_lease VALUES (1,now()+interval '1 hour');
CREATE TABLE counter_log(n int PRIMARY KEY, epoch int);

-- Positive control for this exercise. No claim of an existing Mesh migration API.
CREATE TABLE switch (
  singleton boolean PRIMARY KEY CHECK (singleton),
  holder int NOT NULL, epoch int NOT NULL, expires timestamptz NOT NULL,
  high int NOT NULL, content bytea NOT NULL, proofs int NOT NULL, evidence bytea NOT NULL,
  CHECK(proofs BETWEEN 0 AND high)
);
INSERT INTO switch VALUES (true,11,1,now()+interval '1 hour',0,
  decode(repeat('00',32),'hex'),0,decode(repeat('00',32),'hex'));
CREATE TABLE timeline(n int PRIMARY KEY, body bytea NOT NULL);
CREATE TABLE originals(n int PRIMARY KEY REFERENCES timeline, request bytea NOT NULL, answer bytea NOT NULL);
