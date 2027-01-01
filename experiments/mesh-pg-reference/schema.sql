-- Synthetic single-workspace rows. Times 10 and 11 mean due now and due later.
CREATE TABLE gate (gate_key text PRIMARY KEY, gate_state text NOT NULL);
INSERT INTO gate VALUES ('chat', 'open');

CREATE TABLE task (
  operation_id int PRIMARY KEY, status text NOT NULL, visible_at timestamptz NOT NULL,
  attempt int NOT NULL DEFAULT 0, lease_owner text, lease_until timestamptz,
  serialize_key text, concurrency_key text, concurrency_max int
);
CREATE UNIQUE INDEX mesh_op_serialize_uniq ON task (serialize_key)
  WHERE serialize_key IS NOT NULL AND status = 'running';
INSERT INTO task (operation_id, status, visible_at) VALUES
  (1, 'runnable', now()), (2, 'runnable', now()), (3, 'runnable', now() + interval '1 day');

CREATE TABLE slot (id int PRIMARY KEY, holder int);
INSERT INTO slot VALUES (1,NULL),(2,NULL);
CREATE TABLE message (id int PRIMARY KEY, content text NOT NULL, created_at int NOT NULL, position int NOT NULL);

-- The application has a per-operation seq. Position is a separate, preassigned fixture cursor.
CREATE TABLE event (
  event_id text PRIMARY KEY, operation_id int NOT NULL, seq int NOT NULL,
  payload jsonb NOT NULL, position int NOT NULL UNIQUE
);
CREATE TABLE consumed (event_id text PRIMARY KEY);
CREATE TABLE journal (
  operation_id int NOT NULL, step_id text NOT NULL, request text NOT NULL, result jsonb NOT NULL,
  PRIMARY KEY (operation_id, step_id)
);
