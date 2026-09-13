-- Every fee entry of the run with its decision, evaluated in source commit order (load_seq)
-- across the whole manifest (R20, KTD9), so full and incremental builds decide alike:
--   - a later entry reusing a fee_entry_id with other content: rejected fee_entry_conflict;
--   - an earned entry: accepted;
--   - a reversal whose referenced entry is not in the manifest: staged;
--   - a reversal of an entry that is not earned, or of another currency, booking or property:
--     rejected reversal_mismatch, so a reversal never moves fee revenue to another booking or
--     region (KTD53);
--   - otherwise reversals of one parent are taken in commit order, and one that would take the
--     reversed total past the earned amount is rejected over_reversal.
{% set computed %}
with recursive entries as (
  select * from {{ this_run(ref('stg_fee_entry')) }} as f
), firsts as (
  select distinct on (fee_entry_id) load_seq from entries order by fee_entry_id, load_seq
), kept as (
  select e.* from entries as e join firsts using (load_seq)
), reversals as (
  select
    r.load_seq, -r.fee_minor as reversed_minor, p.load_seq as parent_seq, p.fee_minor as parent_minor,
    case
      when p.load_seq is null then 'staged'
      when p.entry_type <> 'earned' or p.currency <> r.currency or p.booking_id <> r.booking_id
        or p.property_id <> r.property_id then 'reversal_mismatch'
    end as precheck
  from kept as r
  left join kept as p on p.fee_entry_id = r.reversed_entry_id
  where r.entry_type = 'reversal'
), candidates as (
  select *, row_number() over (partition by parent_seq order by load_seq) as n
  from reversals
  where precheck is null
), running (parent_seq, n, load_seq, accepted, reversed_total) as (
  select parent_seq, n, load_seq, reversed_minor <= parent_minor,
         case when reversed_minor <= parent_minor then reversed_minor else 0 end
  from candidates
  where n = 1
  union all
  select c.parent_seq, c.n, c.load_seq, r.reversed_total + c.reversed_minor <= c.parent_minor,
         r.reversed_total + case when r.reversed_total + c.reversed_minor <= c.parent_minor then c.reversed_minor else 0 end
  from running as r
  join candidates as c on c.parent_seq = r.parent_seq and c.n = r.n + 1
)
select
  e.run_id, e.load_seq, e.fee_entry_id, e.booking_id, e.property_id, e.entry_type, e.fee_minor, e.currency,
  e.effective_at, e.reversed_entry_id, e.content_hash,
  case
    when k.load_seq is null or rv.precheck = 'reversal_mismatch' or not run.accepted then 'rejected'
    when rv.precheck = 'staged' then 'staged'
    else 'accepted'
  end as decision,
  case
    when k.load_seq is null then 'fee_entry_conflict'
    when rv.precheck = 'reversal_mismatch' then 'reversal_mismatch'
    when not run.accepted then 'over_reversal'
  end as reason
from entries as e
left join kept as k using (load_seq)
left join reversals as rv using (load_seq)
left join running as run using (load_seq)
{% endset %}
{{ carry_forward(computed, 'fee', "load_seq") }}
