-- An accepted subscription request can still fail on the first delivery.
\set ON_ERROR_STOP on
SELECT pg_backend_pid()::bigint AS channel \gset
SELECT id, epoch FROM kyber.subscribe(:channel, 'SELECT now()') \gset
SELECT sub = :id AND body::jsonb->>'code' = '0A000' AS refused,
       body::jsonb->>'error' AS message
FROM kyber.next(:channel, 0, 5000, :epoch) \gset
SELECT kyber.unsubscribe(:id);
\echo :message
\if :refused
  \echo Expected clock refusal observed.
\else
  DO $$ BEGIN RAISE EXCEPTION 'Expected a Kyber clock refusal (0A000)'; END $$;
\endif
