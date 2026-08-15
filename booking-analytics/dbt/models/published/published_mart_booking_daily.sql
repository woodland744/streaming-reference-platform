-- The rows of published generations only (KTD59): a run that ops.publish never accepted returns
-- nothing here, whatever wh holds for it. The dashboard and the metric SQL read only these views.
{{ config(alias='mart_booking_daily') }}
select m.*
from {{ ref('mart_booking_daily') }} as m
where m.run_id in (select p.run_id from {{ source('ops', 'publication') }} as p)
