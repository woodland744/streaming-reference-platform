# Evidence

One file per milestone, `m<N>.md`, with the gate results for that milestone (R41).

- `raw/` holds logs and Docker facts from each run and is not committed; evidence files
  quote the values they rely on.
- A check status is exactly `passed`, `failed`, `unavailable` or `pending: <reason>`.
  `scripts/evidence.py` refuses anything else.
- An environment condition (time zone, locale, caps, users) is asserted inside the run that
  claims it, and the evidence records what the runtime reported, not what was requested.
- Docker facts come from `scripts/docker_facts.sh` on the host; `dev` has no Docker socket.
