# HuBMAP Files Search API Dataloader

Field mapping from HuBMAP's file-grain search index to the CFDB data model. HuBMAP is a `rest_api` DCC: `cfdb sync hubmap` builds documents directly from the live index — no C2M2 zip download, no TSV load, no Rust materializer run, and no post-load enrichment or pruning stages. The file query filters on `data_access_level: public` server-side, which is what retired the pruning pass the C2M2 path needed: the index holds only public files today, and the filter keeps that true of the load if the index ever admits others. Only files from **processed** datasets are loaded; see [Processed datasets only](#processed-datasets-only).

## Source Endpoints

| Endpoint | Role | Pagination |
|----------|------|------------|
| `POST https://search.api.hubmapconsortium.org/v3/files/search` | One Elasticsearch document per file; the primary stream | `search_after` on `file_uuid.keyword`, batches of 1000 |
| `POST https://search.api.hubmapconsortium.org/v3/portal/search` | One document per dataset, walking entity types `Dataset` and `Support`; prefetched once into an in-memory map keyed by `uuid` | `search_after` on `_id`, batches of 1000 |

The files index is ~9.9M documents, 98% of them `.tif` microscopy tiles, so the loader applies a configurable filename-suffix allowlist **server-side** (a `terms` filter on `file_extension.keyword`, plus a `rel_path` suffix match for compound suffixes such as `.ome.tif`) and the excluded files never cross the wire.

Organ codes need no request: they map through `HUBMAP_ORGAN_TO_UBERON` in `services/ontology_mappings.py`, a checked-in snapshot of the UBKG organs endpoint (`ontology.api.hubmapconsortium.org/organs?application_context=HUBMAP`, taken 2026-11-20) with UBERON labels from OLS4. See [Collection Mapping](#collection-mapping).

Every search page is attempted up to three times, with backoff, on a transport error, a timeout, or an HTTP 429, 500, 502, 503 or 504, since re-sending the same `search_after` page is idempotent. A 200 that is partial — failed shards, an upstream `timed_out`, or no hits envelope — is treated the same way rather than walked past, because Elasticsearch answers 200 with whatever the healthy shards returned and the walk would otherwise resume past documents it never received. A failure that outlasts the attempts raises.

Two results are refused outright rather than loaded. A files walk that drains cleanly with no documents raises instead of clearing the slice: a mapping change on the index, or an allowlist that matches nothing, returns a well-formed empty page, and for a submission one stream owns an empty answer is a fault, never a result. And the first page of each walk — files and datasets alike — asks for an exact total (`track_total_hits`), so a walk that ends with fewer documents than the index reported raises. An empty dataset map is refused the same way, before the cutover lock, so the previous slice keeps being served, and so is a partial one.

One malformed document costs only itself, and a malformed enrichment block costs only that block. Each document is transformed and then validated against `FileMetadataModel` before it is stored. Validation matters because the API builds the model for every document on a page, so one stored document of the wrong shape would fail every page holding it. A document that fails sheds only the enrichment that fails: each block — its subjects' donor demographics, its collection's dataset enrichment — is first tried alone, and both are shed only when neither alone lets the document validate. Every block shed is counted (`degraded:subject_extra`, `degraded:collection_extra`, logged as a warning), so a malformed dataset field never costs the donors' valid demographics, nor the reverse: a donor reporting two races where one string is expected would otherwise drop every file of every dataset naming that donor. A document whose core file fields still fail is skipped and counted. The integrity and extension tallies count only stored documents. Files the index lists with no `size`, `md5_checksum` or `sha256_checksum` are stored with that field null and counted per field, so the sync log shows the shortfall (4 of the 51,816 files an earlier, genomics-only allowlist matched had no size; none survives the processed-only rule). A `size` of exactly 2,147,483,647 is stored as null too, and counted separately: it is the index's 32-bit ceiling rather than a size — 263 public files carry it, and a sampled `.qptiff` among them is really 3,287,888,901 bytes. That has a cost: `/data` answers any Range request against an unknown size with 416, so such a file can be fetched whole but not range-read, which is how image viewers read. Storing the clamp would be worse — a wrong `Content-Range` total, and 416 for every range past 2 GiB. No processed file carries the clamp today; every allowlisted one is in a raw dataset or one missing from the dataset index.

## Entity Construction

There is no entity matching. The C2M2 path had to join its TSVs to the Search API through heuristics — collection `persistent_id` against `doi_url`, donor uuid substring-matched inside subject `local_id`, files matched by filename basename within a dataset — and each heuristic was a place for records to fall through. The files index names its parent dataset and donors directly, so every entity is constructed, not matched:

| CFDB Entity | Built from |
|-------------|-----------|
| File | The files-index document itself; `local_id` is `file_uuid` |
| Collection | The file's parent dataset: `local_id` is `dataset_uuid`, one collection per file |
| Subject | The file's `donors[]`: `local_id` is the donor uuid |
| Anatomy | The file's `organs[]`, with UBERON terms from the checked-in organ table |

Dataset-level context the files index does not carry — donor demographics, pipeline, processing state, genome assembly — is prefetched from the dataset index (~11.8k documents) into memory and joined by `dataset_uuid` during transformation, so documents land fully populated in a single insert pass. The walk covers two entity types, because a file's `dataset_uuid` can name either: `Dataset`, and `Support`, which is how HuBMAP files its image pyramids (1,585 entities, every one processed). A Support entity carries the same pipeline, processing and donor fields as a Dataset. A dataset whose context is sparse still loads its files, without the missing fields.

## Processed datasets only

A file is loaded only when its dataset's `processing` is `processed`. Raw datasets hold acquisitions — instrument tiles, slide scans, per-channel stacks — that the portal serves and analysis starts from, while processed ones hold the pipeline outputs and the viewer-ready image pyramids. The dataset index is the only source of that state (the files index carries no processing field), but the dataset map is complete before the file walk starts, so the rule still runs on the server: the files query carries a `terms` filter on `dataset_uuid` listing the processed datasets (3,008 on 2026-11-23, well under Elasticsearch's term limit), and raw datasets' files never cross the wire under the cutover lock. The transform repeats the check as a backstop. What the filter hides is counted by one aggregation over the files index, run before the lock. Three kinds of file are skipped and counted separately in the sync log: those from a `raw` dataset (54,781 of the 117,438 allowlisted files on 2026-11-23, logged at info, since it is policy); those whose dataset carries no recognized `processing` value — neither `processed` nor `raw` — which is upstream drift rather than policy (none today, logged as a warning, since a dropped or renamed field would otherwise make a whole entity type vanish behind the policy count); and those whose dataset is absent from the dataset map, which cannot be confirmed processed (11, logged as a warning, since a large count means a broken join). Measured against an earlier, genomics-only allowlist that no deployed environment ever held, 15,054 of its 51,816 files came from raw datasets, including all 2,723 `.nii.gz` NIfTI masks, whose assets URLs answer 404.

The same pre-lock count sizes the load before the slice is committed to it. A stream that yields nothing is refused once it runs, but a partial drift — an entity type renamed, a `processing` value changed on one type — would otherwise clear the slice at its first batch and replace it with whatever survived. So when the count offers fewer loadable files than `HUBMAP_MIN_SLICE_RATIO` (default 0.5) of the slice currently served, the sync refuses before taking the lock, logs the skip counts, and keeps the slice. Set it to `0` to accept a genuine large shrink upstream. The floor compares against whatever slice is served, whichever loader wrote it, and the C2M2 loader kept every file of every public dataset in its datapackage — far more than this loader's processed-only load — so the first sync on a database still holding a C2M2-era slice refuses too: run that one sync with `HUBMAP_MIN_SLICE_RATIO=0`.

The `id_namespace` is `https://hubmapconsortium.org` (configured in `dcc_registry.py`), mirroring the ENCODE convention of using the portal URL rather than the C2M2 tag-URI. Every sync clears and rebuilds the HuBMAP slice, so the namespace change carries no continuity cost for the documents themselves; the one cost is the slice floor below, which the first sync over a slice the C2M2 loader wrote has to be told to skip.

## Extension Allowlist

`HUBMAP_FILE_EXTENSIONS` — comma-separated filename suffixes, case-insensitive, leading dot optional (`h5ad, .MTX` and `.h5ad,.mtx` configure the same thing). A suffix with more than one dot is compound: the index records only a file's last suffix, so `.ome.tif` matches files whose `file_extension` is `.tif` and whose `rel_path` ends in `.ome.tif`, ignoring case. The path match runs on `rel_path.keyword`, which the index maps with `ignore_above: 256`, so a file whose path is longer than 256 characters is silently left out — and the walk's exact-total check runs the same filter, so it cannot notice. No public file's path is that long today. Unset applies the default below. Set-but-empty skips the HuBMAP sync entirely with a warning and leaves the existing HuBMAP slice in place, the same outcome an empty `ENCODE_ANNOTATION_TYPES` has for ENCODE's annotation phases; draining an empty stream instead would read as an authoritative empty result and delete the slice.

Default: `.h5ad`, `.h5mu`, `.h5`, `.hdf5`, `.gz`, `.mtx`, `.arrow`, `.parquet`, `.bed`, `.narrowpeak`, `.bam`, `.sf`, `.snap`, `.csv`, `.tsv`, and the image formats `.ome.tif`, `.tiff`, `.qptiff`, `.svs`, `.ndpi`, `.scn`, `.czi`, `.vsi`, `.ets`, `.png`, `.jpg`. On 2026-11-23 that matched 117,438 public files, of which the processed-only rule kept 62,646, against the 9.7M `.tif` files the default excludes. It is not purely genomics, because an outer extension cannot say what a file holds:

- `.tif` is admitted only as `.ome.tif`. The index names every TIFF `.tif`, so OME-TIFF images (7,529 loaded, 4,532 of them pyramids from Support entities) and 9.7M acquisition tiles share an extension, and only the compound suffix separates them. `.tiff` needs no such guard: its 3,126 processed files are all `.ome.tiff`.
- The slide-scanner formats (`.qptiff`, `.svs`, `.ndpi`, `.scn`, `.czi`, `.vsi`, `.ets`) are in the allowlist but load nothing today: every one sits in a raw dataset. They are listed so a processed scan is taken when one appears. The same holds for `.jpg` (3,956 public files) and `.parquet` (80): all sit in raw datasets on 2026-11-23.
- `.png` (15,236 loaded) is mostly rendered previews and QC figures from the segmentation pipelines rather than primary images.
- `.csv` (28,567 loaded) is mostly imaging-derived tables from the Cell DIVE, CODEX and MIBI segmentation pipelines.
- `.gz` is mostly not genomics either: 2,524 of the 3,089 loaded map to no `file_format` — 1,840 salmon `aux_info` files (`fld.gz`, `observed_bias.gz`, `expected_bias.gz` and `observed_bias_3p.gz`, 460 each) and 684 alevin matrices (`quants_mat.gz` and `quants_tier_mat.gz`, 342 each). The rest are compressed MTX (329), BED (118) and `.tar.gz` archives (118).
- `.bcf` is deliberately **not** in the default. Every `.bcf` in the index (1,851) is a CODEX raw-acquisition sidecar (`raw/Cyc1_reg1/1.bcf`), not binary VCF. `bcf` maps to no format either, so an operator who opts them in gets files with no `file_format` rather than ones labelled as variant calls.

## File Mapping

| CFDB Field | Source | Notes |
|------------|--------|-------|
| `local_id` | `file_uuid` | HuBMAP issues no file accessions; `accession_id` is explicitly null ([#102](https://github.com/abdenlab/cfdb/issues/102)) |
| `filename` | `rel_path` basename | Full path kept on `extra.hubmap.rel_path` |
| `size_in_bytes` | `size` | Stored as a BSON integer (int32 or int64 by magnitude), never a string — the C2M2 TSV path stored it as a string, which left size filters inert. Null when the index reports its 32-bit ceiling, 2,147,483,647, in place of a size |
| `md5` / `sha256` | `md5_checksum` / `sha256_checksum` | Real per-file checksums; the C2M2 TSVs lacked or mistyped both |
| `file_format` | filename, compression suffix stripped | EDAM-mapped from the inner extension, so `x.fastq.gz` maps to FASTQ rather than nothing. The last two segments are tried first, so `x.ome.tif` maps to OME-TIFF (`format:3727`) rather than TIFF. The vendor slide formats have no EDAM term and carry minted `cfdb:` tokens |
| `compression_format` | filename suffix | Same derivation and absent-when-undetermined contract as ENCODE |
| `access_url` | `https://assets.hubmapconsortium.org/{dataset_uuid}/{rel_path}` | Path segments percent-encoded. `/data` streams it directly, without DRS resolution. Sampled URLs resolve without authentication, but not every one does: at least one Published CODEX dataset (`HBM366.XKPX.554`) answers 403, some root-level `*-metadata.tsv` files 404, and samples have drawn transient 5xx. A `/data` GET returns those as their own status (403, 404, 502), checked before any byte is sent; a HEAD on a directly streamed file is answered from the stored metadata without contacting the host, so it reports 200 for a file the host would refuse, while a HEAD on a format the workflow preprocesses answers 404 until its artifact is cached. The assets host answers 403 to curl's default user agent and serves the same file to any other, so check reachability by hand with `-A` set; a 403 seen from curl says nothing about the file. Every Cell DIVE `.nii.gz` sampled answered 404, which is one reason the loader takes processed datasets only |
| `status` | `dataset_status` | e.g. `"Published"` |
| `data_access_level` | `data_access_level` | `"public"` on every document in this index |
| `genome_assembly` | dataset `ingest_metadata.workflow_description` | Regex-extracted and canonicalized; mirrored on `extra.hubmap.genome_assembly`. See below. |
| `extra.hubmap.is_data_product` | `is_data_product` | The index serializes it as the strings `"True"`/`"False"`; parsed to a bool, and left absent when missing or unrecognized rather than defaulted to `false` |

## Collection Mapping

One collection per file: its parent dataset.

| CFDB Field | Source |
|------------|--------|
| `local_id` | `dataset_uuid` |
| `name` | `dataset_hubmap_id` (e.g. `HBM339.XXWC.842`) |
| `persistent_id` | `https://portal.hubmapconsortium.org/browse/dataset/{dataset_uuid}` |
| `experiment_type` | `dataset_type` |
| `analyte_class` | `analyte_class` |
| `anatomy[]` | `organs[]` — UBERON id and UBERON label from the checked-in organ table by `code`. The name is the UBERON label (`left kidney`), not UBKG's display term (`Kidney (Left)`) or the document's own `label`, which drifts between files for the same code (`Main Bronchus (Right)` vs `Bronchus (Right)`); either would give one id more than one name across files and DCCs |

The table is a static snapshot rather than a per-sync UBKG fetch for two reasons: a fetch that failed would have stripped anatomy from the whole slice for a sync, and UBKG's display terms are not UBERON labels. UBKG's `organ_uberon` is not always UBERON either: the lateral organs (left/right knee, mammary gland, tonsil) carry FMA ids there, so the table maps them to the side-neutral UBERON parent UBKG names under `category` (e.g. `RN` Knee (Right) → `UBERON:0001465` knee), losing the side rather than storing an id that does not resolve in UBERON. Two UBKG terms name the wrong anatomy outright and are corrected: `MB` (Manubrium) maps to `UBERON:0002205` manubrium of sternum, where UBKG gives `UBERON:2001553`, a teleost term; and `PR` (Prostate) maps to `UBERON:0002367` prostate gland, where UBKG gives `UBERON:0000079`, the whole male reproductive system. A code the table does not know — one HuBMAP adds later — is skipped and counted rather than given a fabricated id, and the sync logs the unmapped codes until the table is extended.

### `extra.hubmap` (`EnrichedHubmapCollection`), joined from the dataset index

| CFDB Field | Source | Type |
|------------|--------|------|
| `pipeline` | `pipeline` | string |
| `processing` | `processing` | string |
| `group_name` | `group_name` | string |
| `visualization` | `visualization` | bool |
| `vitessce_hints` | `vitessce-hints` | string[] |
| `metadata` | — | Not populated: only raw datasets carry assay `metadata`, and only processed datasets' files load, so the loader does not fetch it. The field stays in the model |
| `dataset_status` | files-index `dataset_status` | string |

## Subject Mapping

One subject per entry in the file's `donors[]`, with `local_id` the donor uuid and `taxonomy` fixed to Homo sapiens (HuBMAP is human-only). Demographics come from the dataset index, joined by donor uuid: from each dataset's `donor.mapped_metadata` and from every entry of its `donors[].mapped_metadata`, so a donor of a pooled dataset joins even when no dataset names it singly. HuBMAP returns most fields as single-element lists, which are unwrapped to scalars. A file whose donor is absent from the dataset index still loads, without demographics, and the sync counts and logs those join misses; a file whose dataset is absent is skipped and counted instead, since nothing then says the dataset is processed. Malformed dataset or donor shapes in the dataset index cost only that dataset or that donor's demographics, never the whole prefetch. A document too malformed to transform is skipped and counted rather than failing the sync.

Stored on `subjects[].extra.hubmap` (`EnrichedHubmapSubject`):

| CFDB Field | Type | Example |
|------------|------|---------|
| `sex` | string | `"Female"` |
| `race` | string | `"White"` |
| `age_value` / `age_unit` | float / string | `67.0`, `"years"` |
| `height_value` / `height_unit` | float / string | `170.0`, `"cm"` |
| `weight_value` / `weight_unit` | float / string | `80.0`, `"kg"` |
| `body_mass_index_value` / `body_mass_index_unit` | float / string | `28.5`, `"kg/m2"` |
| `cause_of_death` | string | `"Anoxia"` |
| `death_event` | string | `"Cardiac death"` |
| `mechanism_of_injury` | string | `"Blunt injury"` |
| `medical_history` | string[] | `["Diabetes", "Hypertension"]` |
| `social_history` | string[] | `["Smoking"]` |

## Genome Assembly Extraction

The Search API has no structured `genome_assembly` field; assembly is extracted by regex from the dataset's free-text `ingest_metadata.workflow_description`. Recognized patterns and their canonical forms:

| Pattern | Canonical |
|---------|-----------|
| `hg38`, `GRCh38` | `GRCh38` |
| `hg19`, `GRCh37` | `GRCh37` |
| `mm10` | `GRCm38` |
| `GRCm39` | `GRCm39` |

HuBMAP is human-only, so the vast majority resolve to `GRCh38`. If no pattern matches, the field is omitted (not defaulted).

## What's Not Available

| Field | Status | Notes |
|-------|--------|-------|
| `accession_id` | Not issued | HuBMAP has no file accessions; files are keyed by uuid ([#102](https://github.com/abdenlab/cfdb/issues/102)) |
| `creation_time` | Not mapped | The index carries only `last_modified_at`, which is a modification time, not a creation time; mapping it would misstate what the field means |
| Index sidecars (`.bai`, `.tbi`) | Not ingested | Not in the allowlist; `/index` builds indexes for the 92 public `.bam` files and the BED/narrowPeak files through the workflow path |
| Per-file sequencing metrics | Not available | The files index carries checksums and size but no per-file QC |
| Biosamples | Not built | The files index names organs and donors but no sample-level entities; anatomy lands on the collection |

## Data Flow

```text
fetch_dataset_metadata_bulk(deadline)   # dataset index -> {dataset_uuid: context}   (outside the cutover lock)
  │                                     # organ codes map through the checked-in table: no fetch
count_files_by_dataset(allowlist)       # one aggregation: skip counts and the slice floor (outside the lock)
  └─> [cutover lock]
        fetch_file_metadata(allowlist, deadline, processed uuids)   # files index, filtered server-side
          └─ transform_file_to_cfdb(...)           # one fully-populated document per file
               └─ insert into files                # single pass, deferred stale clear
      ensure_indexes(files)                        # runs even when the stream fails
```

The whole pipeline is `sync_hubmap` in `services/sync.py`, sharing `_ingest_rows` with the ENCODE path. The prefetch runs before the cutover lock is taken, because the lock gates the whole read surface and the prefetch touches no database state. Every fetch shares one deadline: `HUBMAP_SYNC_TIMEOUT_SECONDS` (default 1800), clamped to end five minutes before the sync lock would turn stale, so a slow upstream can never hold HuBMAP's load past the point where a second sync would be admitted. The sync lock's one-hour staleness counts from its last heartbeat, which the sync records as each DCC starts, so HuBMAP — which runs last, after 4DN and ENCODE — has the full hour to itself rather than whatever the earlier DCCs left of it, and the clamp binds only when the budget exceeds the threshold less the five-minute margin (55 minutes). The stale HuBMAP slice is cleared at the first committed batch of replacement rows (1,000 documents), so an upstream failure before that batch commits — including one partway through it, with rows already buffered — leaves the previous corpus being served rather than empty: the buffered rows are dropped, not flushed. A failure after it does not: the slice is left truncated. So just before taking the cutover lock — after the pre-lock count, which spends the same deadline and against a slow upstream can spend minutes of it — the sync checks how much of the deadline remains, and refuses — logging the remainder and leaving the slice untouched — unless it covers the walk (five minutes). The floor does not scale with the budget, because the walk does not: a `HUBMAP_SYNC_TIMEOUT_SECONDS` at or barely above five minutes refuses every sync rather than truncating the slice on each one, since the dataset prefetch and the count spend from the same budget first.

Two costs remain, shared with ENCODE's identical in-lock design and tracked in [#129](https://github.com/abdenlab/cfdb/issues/129). The file stream holds the cutover lock for as long as it runs — one to two minutes against a healthy upstream, but up to the whole deadline (30 minutes by default) against a degraded one, since each page may be retried until the deadline — and every API request for every DCC that waits longer than the 60-second cutover timeout fails, so a HuBMAP sync is a read outage across the whole API for that long. And a failure after the first batch still leaves a partial slice — loudly, with indexes ensured — which only a staged load swapped in under a short lock would make atomic.

## Rolling back

Rolling the API back past this loader after a HuBMAP sync breaks every HuBMAP `/data` request that streams the file directly — every one except a GET for a BED or narrowPeak file, whose `/data` response is a preprocessed artifact earlier images serve before reaching DRS — along with `?raw=true` and HEAD. BAM is not among the exceptions: its workflow produces only an index, so a BAM `/data` request falls through to DRS and breaks like any other, while BAM `/index` keeps working. Earlier images send every other non-ENCODE file through DRS, whose URI parser answers anything that is not `drs://` with 400, while the documents this loader wrote carry `https://assets.hubmapconsortium.org/...` URLs, and the re-tag that rolls back the image does not touch Mongo. After such a rollback, re-sync HuBMAP on the older image (`cfdb sync hubmap`) to restore the C2M2-shaped documents it expects. Rolling forward again then meets the slice floor over that C2M2-era slice, so run the first sync on the newer image with `HUBMAP_MIN_SLICE_RATIO=0`.
