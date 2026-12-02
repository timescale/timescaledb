-- This file and its contents are licensed under the Apache License 2.0.
-- Please see the included NOTICE for copyright information and
-- LICENSE-APACHE for a copy of the license.

-- Test that the baserel cache is not clobbered if there's an error
-- in a SQL function.
CREATE TABLE valid_ids
(
  id UUID PRIMARY KEY
);

CREATE FUNCTION DEFAULT_UUID(TEXT DEFAULT '') RETURNS UUID AS $$
  BEGIN
    RETURN COALESCE($1, '')::UUID;
  EXCEPTION WHEN invalid_text_representation THEN
    RETURN '00000000-0000-0000-0000-000000000000';
  END;
$$ LANGUAGE PLPGSQL IMMUTABLE;

CREATE FUNCTION KNOWN_ID(UUID, TEXT) RETURNS UUID AS $$
  SELECT COALESCE(
    (SELECT id FROM valid_ids WHERE id = $1),
    DEFAULT_UUID()
  );
$$ LANGUAGE SQL;

SELECT KNOWN_ID(NULL, ''), KNOWN_ID(NULL, '');

-- Nested planning error after a subtransaction abort must not leave
-- baserel cache entries pointing into a released hypertable cache.
CREATE TABLE nested_ht(time timestamptz NOT NULL, value int);
SELECT table_name FROM create_hypertable('nested_ht', 'time');
INSERT INTO nested_ht VALUES ('2025-01-01', 1), ('2025-02-01', 2), ('2025-03-01', 3);

CREATE FUNCTION nested_plan_error(int) RETURNS int AS $$
BEGIN
  BEGIN
    RAISE EXCEPTION 'abort subtransaction';
  EXCEPTION WHEN OTHERS THEN NULL;
  END;
  BEGIN
    PERFORM 1 FROM nested_ht a FULL JOIN nested_ht b ON a.value < b.value;
  EXCEPTION WHEN OTHERS THEN NULL;
  END;
  RETURN $1;
END;
$$ LANGUAGE PLPGSQL IMMUTABLE;

SELECT count(*) FROM nested_ht WHERE value < nested_plan_error(10);
SELECT count(*) FROM nested_ht WHERE value < nested_plan_error(10);
