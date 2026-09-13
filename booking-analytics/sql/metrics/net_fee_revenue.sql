-- Net fee revenue (R21, R22, KTD11): signed earned and reversed fees grouped by their own UTC
-- effective date and historical region, in integer minor units of the one selected currency.
-- Parameters: run_id, date_from (inclusive), date_to (exclusive), currency, regions (NULL = all).
select coalesce(sum(m.net_fee_minor), 0)::bigint as net_fee_revenue_minor
from published.mart_fee_daily as m
where m.run_id = %(run_id)s
  and m.date >= %(date_from)s and m.date < %(date_to)s
  and m.currency = %(currency)s
  and (%(regions)s::text[] is null or m.region = any(%(regions)s::text[]))
