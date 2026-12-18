# Published fault list (gharchive fixture v2)

Fixture: `data/faults/2025-09-03-11.json.gz` (20,019 lines: the first 20,000 real events of hour 11 plus 19 injected lines, shuffled with seed 42, rebuilt by `datasets/gharchive/make_fixture.py`). The expected outcome is `data/faults/expected.json`: 14 quarantined lines with (line_no, reason, id), 4 duplicate lines, 20,001 rows loaded. It was generated independently of every implementation. `verify.py faults` checks it and every language must pass. A language that cannot reproduce a fault is reported as FAILED on that fault, never silently relabelled.

| tag | fault | injected | expected result | reason code |
|---|---|---|---|---|
| F1 | truncated JSON line | 3 | quarantined | malformed_json |
| F2 | invalid UTF-8 bytes (\xff\xfe) inside a string value | 1 | quarantined | malformed_json |
| F3 | valid JSON that is not an object (`[1,2,3]`) | 1 | quarantined | malformed_json |
| F4 | missing `id` | 2 | quarantined (id null) | missing_required |
| F5 | `id` is not an integer (`"abc"`) | 1 | quarantined (id "abc") | missing_required |
| F6 | missing `type` | 1 | quarantined (id known) | missing_required |
| F7 | `created_at` not RFC 3339 | 1 | quarantined | bad_timestamp |
| F8 | late record from hour 10 inside the hour-11 file | 3 | quarantined | out_of_window |
| F9 | `created_at` in hour 12 inside the hour-11 file | 1 | quarantined | out_of_window |
| F10 | exact duplicate line | 3 | first occurrence kept, duplicates counted in `dup_in_file` | none |
| F11 | same id, different content | 1 | first in file order wins | none |
| F12 | PR with `additions` = 123456789012345678901234567890 | 1 | row KEPT, `additions` NULL in silver, payload text lossless | none |

Reason counts: malformed_json 5, missing_required 4, out_of_window 4, bad_timestamp 1. Reason precedence is fixed in SEMANTICS section 2 (a line with a bad id AND a bad timestamp is missing_required).

## Findings from running the fixture on the first two implementations (2026-12-14)
- Go: `encoding/json` replaced invalid UTF-8 with U+FFFD and accepted F2. Fixed by an explicit `utf8.Valid` check. Lesson for the other languages: Java, C# and Julia decoders also substitute by default; strict decoding must be enabled and tested.
- Python: orjson turned the F12 integer into a float in the bronze payload (lossy). Fixed with a stdlib-json fallback for lines with 19+ digit integers; one of the reasons orjson is being replaced.
- The verifier originally could not see the F12 difference (it parsed with orjson too and sampled only 1/97 rows). The payload canonicalization is now arbitrary-precision and always samples rows that carry such integers.

## Drift scenario (S5)
`data/drift/2026-12-02-15.json.gz`: 5,805 real events from 2026-12-02 hour 15 whose PR payload lost 43 of 48 keys versus the 2025 baseline. Expected: 43 removed keys reported, `pr_schema_no_removed_keys` and `closed_pr_features_present_ge_95pct` false, the hour's PRs excluded from gold, watermark `2026-12-02T16:00:00Z`.
