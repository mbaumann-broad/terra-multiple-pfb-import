# Multi-PFB import into a single Terra workspace — capability findings

**Question:** can Terra import more than one Gen3 BioData Catalyst PFB into **one** workspace, with
cWDS translating each file and Rawls upserting the results side by side?

**Short answer:** yes, within the limits tested. Two PFBs, imported concurrently into one workspace
on the **prod** tier, both completed and the workspace held data from the run. The evidence is narrow,
though — see [Limitations of this testing](#limitations-of-this-testing) before relying on it.

## How the multi-PFB test import works

Terra's import service has **no notion of "multiple PFBs"**. Orchestration's `importJob` endpoint
takes one URL. A multi-PFB import is therefore a **client-side fan-out**: the client posts one
`importJob` per PFB URL into the same workspace, receives one `jobId` per POST, and polls every
`jobId` to a terminal status. Behind Orchestration, cWDS runs one translation per job and upserts
each into the same workspace's entity tables in Rawls.

```
N signed PFB URLs ──▶ 1 × Rawls createWorkspace
                  ──▶ N × POST …/importJob   (Firecloud Orchestration → cWDS → Rawls)
                  ──▶ poll N jobIds to terminal
                  ──▶ QC: Rawls entity-type counts
```

This tool exercises that path with `import-qc --url-files` (several signed URLs, one workspace) or
`--kind manifest` (one manifest naming several URLs). Both end in the same fan-out; see
[`import_flow.md`](import_flow.md) for the endpoint-level detail.

## What was tested

| | |
|---|---|
| Tier | prod |
| Date | 2026-09-28 |
| Input | 2 signed Gen3 BDC export URLs (`.avro`), passed via `--url-files` |
| Workspace | one new workspace, `biodata-catalyst/Eugene_Koon_qc_bdc_multi_…_202609281323` |
| Dispatch | `parallel`, `--max_worker 3` (both jobs in flight at once) |
| Poll strategy | `per_job` (what the Terra UI does) |

Command shape:

```bash
terra-import-prototype import-qc --url-files='["./export-url.txt","./export-url2.txt"]' --tier prod
```

## Results

| Check | Outcome |
|---|---|
| One `jobId` per URL | **Yes** — two distinct jobIds returned (`13d96481-…`, `a48dc953-…`) |
| Both jobs reached a terminal success status | **Yes** — 2/2 succeeded |
| Concurrent translation into one workspace | **Worked** — both jobs ran at the same time with no failure |
| Workspace holds data | **Yes** — 14 entity tables, 26,488 rows |
| Status vocabulary from Orchestration | Recognised (PASS) |
| Overall QC | **PASS** |

Timings: workspace create 20 s; both imports submitted and completed in 1.1 min; QC 0.5 s; whole run
1.5 min.

For comparison, a single-PFB run on 2026-09-24 (one export, one job) succeeded in 1.8 min and left 14
tables / 29,021 rows. The row counts come from **different exports** and are not comparable to each
other; they only show that both shapes produce a populated workspace.

## Limitations of this testing

Read the result above as "the mechanism works for a small case", not "multi-PFB import is
characterised".

- **Limited Gen3 data library.** Only a small set of Gen3 BDC exports was available to test with.
  An attempt to use public tutorial data
  (`nih-nhlbi-biodata-catalyst-tutorial-genome-data.s3.amazonaws.com`) was refused by this tool's
  provenance check, because that bucket is not the BDC PFB-export bucket in
  `safety.SIGNED_URL_ALLOWED_PREFIXES`. The tests therefore used real exports only.
- **Only two data sets at a time.** Every multi-PFB run imported exactly two PFBs concurrently.
  Wider fan-outs (tens of PFBs), the effect of `--max_worker` capping, and the `sequential` /
  `sequential-await` dispatch modes were not exercised against a real tier.
- **Gen3 does not offer a multi-PFB import.** As of this writing Gen3 BDC exports one cohort to one
  PFB and hands back one signed URL; it does not provide an option to export or send several PFBs
  as a single import. The multi-PFB input here was assembled by hand — two separate exports, each
  saved to a file, combined with `--url-files`. How a real multi-PFB request would arrive from Gen3
  (a manifest, several URLs, something else) is not yet defined.
- **Limited account access.** The tests ran under Eugene Koon's Terra account, which has access to a
  limited set of data. No controlled-access study outside that access was imported, so behaviour
  around authorization domains on a multi-study import is untested.

### Not covered by any run so far

- **Partial failure** — one job failing while its sibling succeeds. Handled by the tool
  (`BatchResult` keeps survivors) and unit-tested, but not observed on a real tier.
- **Overlapping PFBs** — two PFBs that share entity ids. Whether they merge, overwrite, or conflict
  in Rawls is unverified; QC does not check it.
- **Data correctness** — QC confirms jobs succeeded and entities arrived. It does not automatically compare row
  counts against a source of truth, check values or relationships, or confirm that every PFB's rows
  are present. This was done so manually.
- **`list` poll strategy** — the single-request status endpoint was not compared against `per_job`
  on a multi-job run.
- **dev tier** — the multi-PFB run was prod only.

## Suggested next steps

1. Repeat with a wider fan-out (5, 10 PFBs) once more exports are available, and compare
   `--max_worker` settings and dispatch modes.
2. Deliberately include one good URL with bad data to observe partial failure on a real tier.
3. Import two exports that overlap (same subjects) to see how Rawls resolves shared entity ids.
4. Run the same import with `--poll-strategy list` and `per_job` and compare the answers.
5. Agree with the Gen3 team how a multi-PFB export would be delivered, so the input shape tested
   here matches what the Terra UI will receive.
