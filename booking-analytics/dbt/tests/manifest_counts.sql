-- KTD51: staging holds exactly the rows the run's manifest sealed. A manifest entry whose source
-- row is missing or changed (key and hash no longer match) would otherwise drop out silently.
select 'staging differs from the sealed counts' as problem
from {{ source('ops', 'run') }} as r
where r.run_id = {{ run_id() }}
  and (r.ledger_rows <> (select count(*) from {{ this_run(ref('stg_ledger')) }} as l)
    or r.dimension_rows <> (select count(*) from {{ this_run(ref('stg_dimension_revision')) }} as d)
    or r.fee_rows <> (select count(*) from {{ this_run(ref('stg_fee_entry')) }} as f))
