-- The R35 indicators the evaluator computes from the database (U17, KTD72). Each statement is
-- named by its "-- name:" line; parameters are psycopg named parameters. The freshness inputs are
-- not here: the sampler reads published.freshness, the same view the dashboard status reads.

-- name: completeness
-- Of the eligible event IDs (the producer's manifest minus its declared invalid ones), those the
-- ledger accepted by the batch closure plus 60 seconds.
SELECT e.event_id, l.accepted_at IS NOT NULL AND l.accepted_at <= %(deadline)s AS accepted
FROM unnest(%(eligible)s::text[]) AS e (event_id)
LEFT JOIN ingest.ledger AS l ON l.event_id = e.event_id
ORDER BY e.event_id;

-- name: uniqueness
-- Duplicate business keys: ledger revisions per (booking, version), and published facts per booking.
SELECT (SELECT count(*) - count(DISTINCT (booking_id, booking_version)) FROM ingest.ledger) AS ledger_duplicates,
       (SELECT count(*) - count(DISTINCT booking_id) FROM wh.fct_booking
        WHERE run_id = (SELECT run_id FROM ops.published_pointer)) AS fact_duplicates;

-- name: referential_integrity
-- References the published run could not resolve, and fee facts whose booking is not a fact.
SELECT (SELECT count(*) FROM wh.unresolved_keys WHERE run_id = (SELECT run_id FROM ops.published_pointer)) AS unresolved,
       (SELECT count(*) FROM wh.fct_booking_fee AS f
        WHERE f.run_id = (SELECT run_id FROM ops.published_pointer)
          AND NOT EXISTS (SELECT 1 FROM wh.fct_booking AS b WHERE b.run_id = f.run_id AND b.booking_id = f.booking_id))
         AS orphan_fees;
