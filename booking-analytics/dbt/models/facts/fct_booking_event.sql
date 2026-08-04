-- One row per accepted booking event in the run's manifest.
select * from {{ this_run(ref('stg_ledger')) }} as l
