# 4. A rejected row is data, not an exception

**Status:** accepted · **Date:** 2026-08-07

## Context

Files sent by other people are wrong. Not occasionally — as a rule. Quantities exported as
`twelve`, dates in three formats in one file because three people maintained the export, a
trailing column that appeared when someone added a field upstream.

There are two reflexes. Raise on the first bad row, which throws away the 4,999 good rows in the
chunk and tells the operator about one problem at a time. Or log a warning and carry on, which
means the answer to "what was wrong with my file" lives in a log aggregator the person who
uploaded it does not have access to.

## Decision

Every refused row is a row in `ingest_rejects`, with the line number it had in the uploaded file,
the name of the rule that refused it, a detail, and the raw text as sent.

Rules have names — `quantity_not_a_number`, `wrong_field_count`, `bad_timestamp` — and the API
groups by them. `GET /api/v1/jobs/{id}/rejects` answers with the summary first and the rows
second, because nobody fixes a 60,000-row file one line at a time. They find that 900 failures
came from one rule, fix the export, and upload again.

**Syntax is judged before meaning.** A row whose quantity is `twelve` *and* whose date is
nonsense is reported as a malformed quantity, full stop. Reporting whichever rule happened to run
first makes the error report unstable between runs, and an operator fixing one column at a time
never converges. This mirrors the ordering in `pos-ledger-api`'s import endpoint, for the same
reason.

**Line numbers are the file's own**, with the header as line 1, so a number in the report can be
pasted into an editor's "go to line". This is why chunks carry `line_from` and why
`plan_chunks` is careful about a missing final newline: an off-by-one makes every number in the
report point at the wrong row, which is worse than not reporting numbers at all.

`ingest_rejects` is keyed by `(job_id, line_no)` exactly like `ingest_rows`, so a reprocessed
chunk does not report the same bad row twice.

## Consequences

- A bad file is diagnosable by whoever sent it, from an HTTP endpoint, without a log search.
- Good rows in a chunk containing bad ones are still ingested. Partial success is the normal
  outcome, and the job status distinguishes it from the other two: `completed` means every chunk
  was read, which is not the same as every row being accepted.
- Rejects can be large. A file that is wrong in every row stores a copy of itself in
  `ingest_rejects`. Bounding that — a per-job reject cap that fails the job outright — is a
  sensible next step and is deliberately not here yet.
- Adding a rule means adding a name, and the name becomes part of the API's contract. Renaming
  one silently changes what a client's grouping shows.
- The `raw` column holds whatever was uploaded, so it inherits whatever was in the file. It is
  returned as a JSON string and never interpolated anywhere.
