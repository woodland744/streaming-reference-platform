-- Daily net fee series by UTC fee effective date (KTD11): the same filters as net fee revenue.
select m.date, sum(m.net_fee_minor)::bigint as net_fee_minor
from published.mart_fee_daily as m
where m.run_id = %(run_id)s
  and m.date >= %(date_from)s and m.date < %(date_to)s
  and m.currency = %(currency)s
  and (%(regions)s::text[] is null or m.region = any(%(regions)s::text[]))
group by m.date
order by m.date
