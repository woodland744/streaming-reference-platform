-- The rows of published generations only (KTD59): a run that ops.publish never accepted returns
-- nothing here, whatever wh holds for it. The dashboard and the metric SQL read only these views.
{{ config(alias='fct_booking') }}
select m.*
from {{ ref('fct_booking') }} as m
where m.run_id in (select p.run_id from {{ source('ops', 'publication') }} as p)
