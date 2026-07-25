# Fixture and vector generators

These scripts write the committed vector and fixture files. Every expected value in them
(canonical strings, contract outcomes, final booking rows, late identities, marts, metrics)
was worked out by hand and typed in; the scripts only expand compact tuples and serialise.
They never call the canonicaliser, the validators or any rule of the system under test.

| Script | Writes |
|---|---|
| `canonical_vectors.py` | `contracts/vectors/canonical-hash.json` |
| `schema_cases.py` | `contracts/vectors/schema-cases.json` |
| `scenarios.py` | `scenarios/*.json`, `scenarios/config/default.json`, `booking-analytics/fixtures/{dimensions,fees,expected}/*.json` |

Regenerate from the repo root, then re-render the review page:

```
python scripts/fixtures-gen/canonical_vectors.py .
python scripts/fixtures-gen/schema_cases.py .
python scripts/fixtures-gen/scenarios.py .
make fixtures-doc
```

`tests/python/test_fixture_generators.py` runs all three into a temporary directory and fails
unless the output equals the committed files byte for byte, so the files and their generators
cannot drift apart.

## Escape-sensitive values

The scripts are ASCII-only, and the test enforces it. Some editing tools silently turn the
text ` ` into the character U+2028, which would change a vector without any visible
diff. So:

- an expected non-ASCII character is built with `chr()`, for example `chr(0x2028)`;
- a JSON escape inside an input is built from pieces, for example `BS + "u" + "2028"` with
  `BS = "\\"` (see `u()` in `canonical_vectors.py`);
- output is written with `json.dump(..., ensure_ascii=True)`, so the committed JSON files are
  ASCII too and every non-ASCII character in them is a visible `\uXXXX` escape.
