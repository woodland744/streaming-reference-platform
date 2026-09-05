-- The one change of the R38 query experiment (U18, KTD73), applied only by
-- scripts/benchmark_query.py to its own database, never by database/migrate.py: an index matching
-- the filtered booking query's predicates (run, currency, booking time).
CREATE INDEX fct_booking_run_currency_booked_at ON wh.fct_booking (run_id, currency, booked_at);
