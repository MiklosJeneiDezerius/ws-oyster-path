# Developer-first step-by-step tutorial: build the Oyster data platform

> **How to use this tutorial:** use the six-day plan to navigate the detailed
> lessons. The current implementation guide describes what is checked in now;
> the lessons explain the concepts, decisions, and incremental exercises behind
> it. Start with the smallest working result and verify each acceptance check
> before moving on.
>
> **Start coding here:** follow the [six-day incremental code path](#six-day-incremental-code-path).
> It says which cell or file to add or replace, what to run, and what to check
> after each change. The later detailed lessons are background and extension
> material, not another sequence to paste over the working result.
>
> **Scope:** use the existing raw-data generator; do not build or modify its
> data-generation notebook. Day 2 loads the four generated entities and
> CustomerAddress into Landing Delta. CustomerAddress needs a supplied source
> file and the loader/configuration extension described in the Day 2 plan.
> The single-Customer E11 code sample is an optional learning probe, not the
> Day 2 completion gate.


> **Current implementation:** the guide immediately below is the reference for
> what is checked in now. The detailed lessons that follow are the main
> educational path, not a separate appendix. They include incremental examples
> and earlier design alternatives; follow their inline **Current code** and
> **REFERENCE ONLY** notes, and verify any implementation step against the
> linked repository files before applying it.

> **Landing implementation update:** The local pipeline definitions use
> `Files/config/oyster_path_core/load_config.csv` and its `type` column to
> select `csv` or `json` in a ForEach/Switch. Unknown types fail the run.
> JSON currently supports `Transaction_Ledger` only; configure each active
> target once because both formats overwrite the same target table.
> The resolver selects a common upper batch timestamp on or before `p_load_date`
> (or the explicitly named `p_batch_folder`); both loaders include all source
> batches up to that boundary, not just the selected folder. Standalone loaders
> accept `p_batch_upper_bound` and, when provided, `p_load_date`.
> A boundary does not freeze files or prove a delivery is complete.
> The local sample configuration is
> [load_config.csv](../../fabric-artifacts/config/oyster_path_core/load_config.csv).
> Git item deployment does not upload Lakehouse Files: separately update the
> Lakehouse configuration before deploying this pipeline. The sample defaults
> to CSV; change only the ledger row to `json` to select the JSON loader.
> `p_simulate_changes=1` creates one changed customer name and seven new ledger
> transactions; it requires at least two customers and does not create address
> changes. Test in an isolated environment before running against real tables.
> The detailed lessons below explain the development choices and exercises;
> where a teaching example conflicts with the current guide, follow the guide
> and the checked-in source files.


## Code-block labels

Every fenced code block is marked with one of these labels:

- **[CORE]** — paste-ready code or commands for the day's minimum target and next-day acceptance gate. Run them in the stated working directory and environment; replace only values explicitly identified as user-specific.
- **[OPTIONAL EXTENSION]** — additional implementation work after the core gate is met; it must not block the next day.
- **[REFERENCE ONLY]** — an existing-implementation example, architecture illustration, or historical/proposed snippet. Check the current repository before reusing it; do not assume it is drop-in code.

The labels describe how to use each snippet in this six-day training plan.
**[CORE]** is copy/paste-ready in the stated context. UI tasks still require
the listed Fabric or Power BI actions. **[REFERENCE ONLY]** examples explain
an implementation or an earlier/proposed design; do not paste them into the
current project without adapting and validating them.

## Six-day delivery plan

The tutorial is split into **six equal training days**. Each day has a clearly bounded **core session of no more than two hours**. The core is the minimum working increment that should be completed before the next day. Everything listed as an extension is an additional task for the remaining time; it must not block the next session.

These are teaching goals, not a claim that every gate has been independently
verified. See the verification boundary in the current implementation guide.

| Day | Core outcome (maximum 2 hours) | Minimum acceptance gate for the next day |
|---|---|---|
| **Day 1 — Fabric workspace and Lakehouse** | Create or confirm the dedicated development workspace, assign capacity and access, and create or confirm `lh_oyster_path`. | The workspace is accessible and capacity-backed; the Lakehouse exists in that workspace. |
| **Day 2 — Load all required entities to Landing Delta** | Run the supplied generator and Landing pipeline for the four generated entities, and include CustomerAddress from a complete address source. | Customer, CustomerAddress, Account, DebitCard, and Transaction_Ledger are queryable Delta tables in the Day 1 Lakehouse. |
| **Day 3 — Establish dbt and describe the sources** | Set up the local dbt project/profile, connect to the Fabric Warehouse, register the Landing sources, and run `dbt debug` plus `dbt parse`. | dbt can connect to the target Warehouse and parse the project with the source definitions. |
| **Day 4 — Build and verify Bronze history** | Build the minimum current-state Bronze models and one customer snapshot; run the essential key/current-row tests. | A successful dbt build creates queryable Bronze output and a verified customer history example. |
| **Day 5 — Build the Silver business model** | Trace the current Bronze-to-Silver transformations, then exercise the customer dimension and transaction fact. Treat separate typed staging as an optional design exercise; it is not in the current graph. | The selected Silver models build and the fact joins through the implemented keys. |
| **Day 6 — Deliver and run the end-to-end demo** | Add the minimum Gold consumer output and a simple master pipeline that invokes the accepted Landing and dbt/Warehouse steps; run and verify it. | One repeatable end-to-end run reaches the Gold output. |

### How to use the remaining time each day

- **First 2 hours:** complete only the day's core path and its acceptance gate. Stop when the gate is met.
- **Remaining time:** choose extensions from that day's list below. Extensions deepen quality, coverage, automation, or operational readiness; they are not prerequisites for the next day.
- If a core task takes longer than expected, defer extensions rather than expanding the core scope.

### Day 1 — Fabric workspace and Lakehouse

**Code route:** [Day 1 resource boundary](#code-day-1-verify-the-development-boundary).

**Core path (0–2 hours)**

1. Read the Oyster business story and agree on the source-to-Landing boundary (`Before Part 0`).
2. Confirm the intended development workspace, capacity, and required access.
3. If no approved workspace exists, create the dedicated development workspace and assign its capacity. Reuse an approved workspace when one already exists; do not create a duplicate.
4. Create the `lh_oyster_path` Lakehouse in that workspace, or verify the existing Lakehouse is available there.
5. Confirm the workspace is accessible and the Lakehouse appears in it. This is the Day 1 acceptance gate.

**Additional tasks for the rest of the day**

- Connect the workspace to the team's Git branch if Git integration is part of the training setup.
- Review `Iteration P3. Agree on the layer boundaries` in preparation for Day 2.

**Do not pull into Day 1 core:** running the generator, loading data, creating pipelines, or setting up dbt. Those begin after the workspace and Lakehouse are ready.

### Day 2 — Load all required entities to Landing Delta

**Code route:** [Day 2 read, write, parameterize and validate](#code-day-2-read-a-file-write-delta-then-parameterize).

**Core path (0–2 hours)**

1. Start from the workspace and `lh_oyster_path` Lakehouse accepted on Day 1.
2. Ensure `load_config.csv` is present in `Files/config/oyster_path_core` in the Lakehouse. Fabric Git integration syncs the definition, not this Lakehouse file; upload the checked-in template if it is missing.
3. Confirm that Customer, Account, DebitCard, and Transaction_Ledger are active Delta entries with type `csv` in the configuration.
4. Run the supplied `nb_generate_deterministic_sample_data` notebook without modifying it; it creates those four entity files, not CustomerAddress.
5. Provide a complete `CustomerAdress_<batch timestamp>_core.csv` source with `AddressID`, `CustomerID`, `AddressType`, `Country`, `PostalCode`, `City`, `Street`, and `HouseNumber`, in the same raw-batch folder as the generated files.
6. Extend the CSV loader's accepted entities and add an active `CustomerAdress` CSV row to `load_config.csv`. Align its physical target with dbt: the optional dbt source defaults to `ld_oys_customeraddress`, while deriving a table name from the misspelled file prefix `CustomerAdress` yields `ld_oys_customeradress`.
7. Run the accepted extended loader manually for all five entities as shown in the code route, or run the existing `pl_jb_landing_delta` pipeline after the address loader/configuration changes are in place. Developing the pipeline from individual activities is deferred to Day 6.
8. Verify all five output tables in Lakehouse Tables: `ld_oys_customer`, `ld_oys_customeraddress`, `ld_oys_account`, `ld_oys_debitcard`, and `ld_oys_transaction_ledger`. Each must be queryable and contain data. This is the Day 2 acceptance gate.

**Current implementation gap:** the checked-in generator, load configuration,
and CSV loader support only the four generated entities. Running the pipeline
unchanged will not create CustomerAddress. Day 2 is not complete until an
address source is supplied and the loader, configuration, and physical table
name are aligned as described above. The expected address columns are also
listed in the dbt source contract.

**Additional tasks for the rest of the day**

- Read and run the one-entity manual load in `Iteration E11` to understand the file-to-Delta mechanics; it is a learning probe, not the Day 2 acceptance gate.
- Work through `Iteration E11a. Select one batch folder` and inspect the shared batch resolver.
- Review how the existing loader validates headers and business keys, selects latest rows, and writes metadata (`Iterations 13–18`).
- Review the config-driven pipeline's Lookup, Filter, ForEach, parallelism, and file-type routing (`Iteration L2`).
- Review the JSON loader as an alternative format. It is not part of the current four-table CSV acceptance path.

**Do not pull into Day 2 core:** developing a new production-grade loader, atomic multi-entity publication, JSON ingestion, or the full raw-to-Gold master pipeline. The existing pipeline handles the four generated entities; the limited CustomerAddress support above is required to meet the five-table Day 2 gate.

### Day 3 — Establish dbt and describe the sources

**Code route:** [Day 3 environment, connection and source registration](#code-day-3-make-dbt-connect-then-register-and-inspect-sources).

**Core path (0–2 hours)**

1. Create the isolated Python environment and initialize the dbt project (`Part I`, Iterations 1–4).
2. Configure the Fabric Warehouse development profile.
3. Register the Landing source tables in dbt (`Part III`, Iteration 10).
4. Run `dbt debug` and `dbt parse`; resolve connection/configuration errors.
5. Confirm the project parses and the sources resolve. This is the Day 3 acceptance gate.

**Additional tasks for the rest of the day**

- Add production outputs and environment-aware schemas (Iterations 5–7).
- Add complete source column names, descriptions, and data types (Iterations 11–12).
- Add source key tests, cross-table batch tests, and freshness policies (Part V, Iterations 19–21).
- Review repository hygiene and the Azure Repos workflow for the dbt project.

**Do not pull into Day 3 core:** all five production models, SCD2 snapshots, or the full semantic model.

### Day 4 — Build and verify Bronze history

**Code route:** [Day 4 projection, types, tests and history](#code-day-4-build-one-bronze-model-then-introduce-history).

**Core path (0–2 hours)**

1. Create the minimum Bronze current-state models for the selected entities (`Part VI`, beginning with Iteration 22).
2. Add one customer snapshot using the project's check strategy.
3. Build the customer snapshot and inspect current and historical rows.
4. Run the essential key and current-row checks.
5. Confirm a repeat build does not unexpectedly corrupt the example. This is the Day 4 acceptance gate.

**Additional tasks for the rest of the day**

- Extend snapshots to the remaining entities (Iterations 23–27).
- Add the immutable transaction-ledger accumulation pattern (Part VII, Iterations 28–31).
- Add generic snapshot and ledger tests (Part VIII, Iterations 32–34).
- Execute the broader Bronze build and demonstrate repeat-run safety and a business change (Part IX, Iterations 35–39).

**Do not pull into Day 4 core:** full Silver/Gold modelling or complex deletion/conflict demonstrations.

### Day 5 — Build the Silver business model

**Code route:** [Day 5 intervals, keys and measured joins](#code-day-5-build-silver-from-inspectable-joins).

**Core path (0–2 hours)**

1. Review the existing Silver configuration and trace how the current models
  type and join Bronze inputs.
2. Inspect the customer dimension and transaction fact, including their keys
  and history assumptions.
3. Build the Silver layer using the current project selection and run its
  acceptance tests.
4. Verify the transaction grain, dimension relationships, and reconciliation
  checks. This is the Day 5 acceptance gate.

**Additional tasks for the rest of the day**

- Design optional persisted staging models and validation for all five Bronze
  entities (Iterations 41–42); these are not part of the current dbt graph.
- Expand customer history and address handling (Iterations 43–46).
- Add account/card dimensions, date/time dimensions, and historical coverage handling (Iterations 47–49).
- Complete the transaction star fact and Silver acceptance tests (Iterations 50–52).
- Start the Gold consumer models (Iteration 53) if the Silver core is stable.

**Do not pull into Day 5 core:** every dimensional edge case, full Gold coverage, or the semantic model/report.

### Day 6 — Deliver and run the end-to-end demo

**Code route:** [Day 6 Gold calculations and incremental orchestration](#code-day-6-develop-gold-then-automate-the-accepted-steps).

**Core path (0–2 hours)**

1. Create the minimum Gold consumer output needed to show the business result (Iteration 53; use the existing project model patterns).
2. Use the existing accepted Landing and DW/dbt components as child steps; do not rebuild them from scratch.
3. Create or adapt a simple master pipeline that runs the accepted Landing step, the dbt/Warehouse step, and then verifies the Gold output (Part XI).
4. Run the master pipeline once and inspect the output. This is the Day 6 acceptance gate.

**Additional tasks for the rest of the day**

- Add the full config-driven Landing pipeline and production-quality master orchestration (Iterations 61–64).
- Add robust parameter selection, logging, retries, failure paths, and environment-specific settings.
- Work through Part XII: feature branch, PR validation, review/merge, Development-to-UAT deployment, and Production approval.
- Build the semantic model/report from the plan in Iteration 60.
- Complete the row-level security hands-on exercise in the current implementation guide.
- Review troubleshooting and the final source index.

**Day 6 scope note:** the source describes some reporting work as a plan rather than a completed implementation. Treat that section as a design/extension task, not as a promised completed artifact.

### Logical cut points in the existing tutorial

Use these section boundaries when teaching from the detailed material:

| Day | Start | Stop before / after |
|---|---|---|
| **1** | `Before Part 0`, through `Iteration P2. Create or confirm the Fabric environment` | Stop when the capacity-backed development workspace and `lh_oyster_path` Lakehouse are available. Do not start generation or Landing ingestion. |
| **2** | `Part 0. Day 3 - Extraction` and the existing Landing implementation guide | Stop after `pl_jb_landing_delta` succeeds and all five required Delta tables, including CustomerAddress, are verified. The manual single-table E11 example is an optional learning probe, not the completion gate. |
| **3** | `Part I. Make dbt work before modelling anything` | Continue through `Part III. Describe the data, then add checks`; stop after source registration and successful `dbt debug` / `dbt parse`. |
| **4** | `Part V. Turn source assumptions into dbt tests` and `Part VI. Introduce SCD2 history, then improve it` | Core stop: one customer snapshot and its checks. Parts VII–IX are extensions unless the group progresses quickly. |
| **5** | `Part X. Build the Silver Kimball star incrementally` | Core stop: minimum customer dimension and transaction fact. Gold models are an extension if time remains. |
| **6** | `Part XI. Orchestrate the end-to-end run` | Core stop: one successful master run reaching a Gold output. `Part XII`, semantic model/report, and RLS are additional tasks. |

---


## Six-day incremental code path

This is the hands-on route through all six days. Do not start by pasting a
complete framework: get one observable result, change one responsibility, and
run it again. The existing project already contains the later stages; in this
checkout, inspect those files before editing and retain their additional logic.
Use a training branch, an approved development workspace/Lakehouse, and a
**separate, empty development Warehouse** for the first snapshot run. Never
reconfigure an existing snapshot table for an intermediate exercise.

The examples remain in English to match the repository's code and contracts.
Each step specifies **Change**, **Run**, and **Check**. A replacement replaces
the named cell/query, not the whole notebook or project. Notebook cells are
executed top to bottom; after a parameter change, rerun every dependent cell.
Do not append an older parameter assignment below the Fabric parameter cell.

| Day | Incremental coding route |
|---|---|
| 1 | [Verify the development boundary](#code-day-1-verify-the-development-boundary) |
| 2 | [Read a file, write Delta, then parameterize](#code-day-2-read-a-file-write-delta-then-parameterize) |
| 3 | [Make dbt connect, then register and inspect sources](#code-day-3-make-dbt-connect-then-register-and-inspect-sources) |
| 4 | [Build one Bronze model, then introduce history](#code-day-4-build-one-bronze-model-then-introduce-history) |
| 5 | [Build Silver from inspectable joins](#code-day-5-build-silver-from-inspectable-joins) |
| 6 | [Develop Gold, then automate the accepted steps](#code-day-6-develop-gold-then-automate-the-accepted-steps) |

**Timebox:** the six-day gates above still apply. Rebuilding every component
from scratch is a deeper exercise, not a promise that all code below fits in
six two-hour sessions. Use the checked-in implementation for an accepted
capability and reserve its reconstruction/negative tests for the remaining time.
Do not skip the five-table Landing gate to keep to a time estimate.

**Execution boundaries**

- **Local PowerShell:** repository and dbt commands; use Windows paths.
- **Fabric PySpark notebook:** built-in `spark`, `display`, and `notebookutils`;
  `Files/...` paths belong to the attached Lakehouse, not the local checkout.
- **dbt SQL/YAML files:** edit in VS Code; dbt renders Jinja and runs T-SQL
  against the Warehouse. Do not paste these files into a Spark SQL cell.
- **Fabric pipeline designer:** add activities and expressions only after the
  corresponding notebook or dbt command has passed its manual check.
- This chapter documents changes to make in training. It does **not** mean
  those notebook/pipeline changes have already been deployed by reading it.

### Code Day 1. Verify the development boundary

#### D1.1. Confirm the resources before writing data

**Change:** no application code yet. In Fabric, use the approved capacity-backed
development workspace and create or confirm `lh_oyster_path`. Confirm your
access. Do not create a duplicate Lakehouse, change permissions, or attach a
production Lakehouse for this exercise.

**Run:** open the Lakehouse and inspect its **Files** and **Tables** areas.

**Check:** record which workspace/Lakehouse you will use on Day 2. There is
deliberately no data generation, notebook execution, or dbt installation on
Day 1. Those are different increments.

### Code Day 2. Read a file, write Delta, then parameterize

#### D2.1. Establish the notebook context and inspect one delivery

**Change:** run the supplied
[generator](../../fabric-artifacts/notebooks/nb_generate_deterministic_sample_data.Notebook/notebook-content.py)
unchanged in the development workspace. Then create a separate training
PySpark notebook named `nb_landing_delta_walkthrough`; attach `lh_oyster_path`
as its default Lakehouse. Do not replace the checked-in loader with the first
experiment.

If configuring the attachment in code, place this in the **first** cell,
before Spark starts. Do not freeze/skip this cell.

> **[CORE]**
```python
%%configure
{
    "defaultLakehouse": {
        "name": "lh_oyster_path"
    }
}
```

**Run:** add an inspection cell after it.

> **[CORE]**
```python
for entry in notebookutils.fs.ls("Files/oyster/landing_raw"):
    print(entry.name, entry.isDir)
```

**Check:** choose the completed delivery made by the generator. Inspect its
files in the Lakehouse UI. A folder being newest does not prove it is complete.
Copy the exact Customer CSV **relative path** for the next step.

#### D2.2. Read one file; do not write anything yet

**Change:** add a reader cell. Replace the angle-bracket path with the actual
file path copied in D2.1; the generator's folder timestamp is not a Python
variable shared with this notebook.

> **[CORE]**
```python
source_path = "Files/oyster/landing_raw/<batch>/Customer_<batch>_core.csv"
df = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("mode", "FAILFAST")
    .load(source_path)
)
display(df.limit(10))
df.printSchema()
source_count = df.count()
if source_count == 0:
    raise ValueError(f"No data rows in {source_path}")
print(f"Source rows: {source_count}")
```

**Run:** only this reader cell.

**Check:** see `CustomerID`, `FirstName`, and `LastName`, all strings. Fix an
incorrect path or header now; do not add a pipeline to diagnose a file read.
The early Spark reader is a mechanism probe, not the final CSV validator.

#### D2.3. Add a Delta write and a separate read-back

**Change:** add a writer cell below the working reader. The first target has
a training-only name so an incomplete experiment cannot overwrite a dbt source.

> **[CORE]**
```python
target_table = "tutorial_ld_oys_customer"
df.write.format("delta").mode("overwrite").saveAsTable(target_table)
```

**Run:** the writer, then a new verification cell.

> **[CORE]**
```python
loaded = spark.table(target_table)
loaded_count = loaded.count()
if loaded_count != source_count:
    raise ValueError(f"Source/target count mismatch: {source_count}/{loaded_count}")
display(loaded.limit(10))
print(f"Verified {loaded_count} rows in {target_table}")
```

**Check:** the table appears under **Tables**; the CSV still exists under
**Files**. Rerun the same three cells: the count must not double. This proves
overwrite behavior for this input, not business-key uniqueness or SCD2.

#### D2.4. Introduce inputs only after the literal read/write works

**Change:** add one cell after `%%configure`, before the reader, and use
**Toggle parameter cell** in Fabric. Replace `<batch>` with the chosen folder.
These are training inputs; `p_batch_folder` and `p_target_table` are not CSV
loader parameters in the current production contract.

> **[CORE]**
```python
p_root_path = "Files/oyster/landing_raw"
p_batch_folder = "<batch>"
p_in_table_name = "Customer"
p_target_table = "tutorial_ld_oys_customer"
```

Replace the reader cell's literal `source_path` assignment with this path
resolution code. Keep the reader below it, unchanged. Remove the literal
`target_table` assignment from the writer and replace it with
`target_table = p_target_table`.

> **[CORE]**
```python
if not p_root_path or not p_batch_folder or not p_in_table_name or not p_target_table:
    raise ValueError("Root, batch folder, source entity and target table are required")
batch_path = f"{p_root_path.rstrip('/')}/{p_batch_folder}"
matches = [
    entry.name for entry in notebookutils.fs.ls(batch_path)
    if not entry.isDir
    and entry.name.startswith(f"{p_in_table_name}_")
    and entry.name.endswith("_core.csv")
]
if len(matches) != 1:
    raise ValueError(
        f"Expected exactly one {p_in_table_name} CSV in {batch_path}; found {matches}"
    )
source_path = f"{batch_path}/{matches[0]}"
print(f"{source_path} -> {p_target_table}")
```

**Run:** change only the parameter cell to `p_in_table_name = "Account"` and
`p_target_table = "tutorial_ld_oys_account"`. Rerun resolution, read, write,
and verification, in that order.

**Check:** the same logic now reads Account and writes a different table.
Set the entity to `DoesNotExist`: resolution must fail **before** the writer.
Restore Account afterwards. No parameter should be reassigned in a later cell.

#### D2.5. Replace free-form destinations with the source contract

**Change:** after the parameter experiment, stop adding features to the
training notebook. Continue in a development copy of the real
[CSV loader](../../fabric-artifacts/notebooks/nb_csv_load_source_to_ld.Notebook/notebook-content.py).
It already implements the strict parser and latest-key reconstruction that
the simple Spark reader does not. Keep its configuration and parameter cells:

> **[CORE]**
```python
p_load_date = ""
p_batch_upper_bound = ""
p_root_path = "Files/oyster/landing_raw"
p_in_table_name = "Customer"
p_debug = 1
```

**What changed:** `p_root_path` locates raw Landing files; `p_in_table_name`
selects the entity. The output is now derived, not a caller-supplied arbitrary
table. `p_load_date` is an inclusive `yyyyMMdd` cutoff;
`p_batch_upper_bound` is an optional `yyyyMMddHHmmss` upper timestamp.
The loader considers **all** eligible batches, not only one folder.
`p_batch_folder` belongs to the resolver/pipeline, not this notebook.

Extend the existing `core_tables` mapping with the address entry. The complete
mapping is below so there is no implied address-generation code.

> **[CORE]**
```python
core_tables = {
    "Customer": ("CustomerID", ["CustomerID", "FirstName", "LastName"]),
    "CustomerAdress": (
        "AddressID",
        ["AddressID", "CustomerID", "AddressType", "Country",
         "PostalCode", "City", "Street", "HouseNumber"],
    ),
    "Account": ("AccountID", ["AccountID", "CustomerID", "Balance"]),
    "DebitCard": ("CardID", ["CardID", "AccountID", "CardTier"]),
    "Transaction_Ledger": (
        "TransactionID", ["TransactionID", "AccountID", "Amount", "Timestamp"],
    ),
}
```

Replace the existing `table_name = ...` line, not the writer, with:

> **[CORE]**
```python
table_name = (
    "ld_oys_customeraddress"
    if p_in_table_name == "CustomerAdress"
    else f"ld_oys_{p_in_table_name.lower()}"
)
```

`CustomerAdress` is the supplied filename/configuration prefix, including its
spelling; `ld_oys_customeraddress` is the canonical dbt table. Do not let a
silent lowercase conversion choose a different address target.

**Run:** first select Customer, with debug enabled. Do not overwrite any
shared/prod table; this is the dedicated training Lakehouse.

**Check:** the input selector rejects an unsupported entity. The output keeps
the existing loader's `m_*` metadata and current latest-key behavior. Do not
replace those with the older `meta_*` snippets in the background lessons.

#### D2.6. Inspect and test the parser before the writer

**Change:** in the development notebook, split the existing main cell just
before its `schema = StructType(...)` line. The first code cell now ends after
the existing `if not rows: raise ...` guard; the second retains DataFrame
creation, ranking, metadata, and the final write. Do not duplicate the parser.
Add this small diagnostic at the end of the first code cell:

> **[CORE]**
```python
print(f"Validated {len(rows)} raw rows for {p_in_table_name}")
print(f"Required business columns: {required_columns}")
print(f"Target: {p_in_table_name}")
```

**Run:** the parser cell without running the writer. It already parses each
eligible CSV using `csv.DictReader`, checks required/duplicate headers, rejects
malformed field counts and blank business keys, and retains source row numbers.

**Check:** use a separate disposable raw folder to test a missing required
column, a blank key, and an empty delivery. Each must raise an explicit error
before any Delta overwrite. Do not corrupt the accepted delivery to do this.
Restore the accepted root/entity/bound parameters after each negative test.
Its `rows` value is intentionally small-data/driver-side, not a scalable design.

#### D2.7. Add ranking, lineage and persisted-output checks

**Change:** inspect the next existing cell. Its ranking resolves repeated keys;
this is the actual mechanism, not a single-batch `dropDuplicates`:

> **[REFERENCE ONLY]**
```python
latest = Window.partitionBy(business_key).orderBy(
    desc("m_source_dttm"), desc("m_source_file"), col("_source_row").cast("long").desc(),
)
output = (
    raw.withColumn("_rn", row_number().over(latest))
    .filter(col("_rn") == 1)
    .drop("_rn", "_source_row")
    .withColumn("m_valid_dt", lit(valid_date.strftime("%Y-%m-%d")))
    .withColumn("m_company_cd", lit("oyster"))
    .withColumn("m_source_system_cd", lit("oys"))
    .withColumn("m_table_nm", lit(p_in_table_name))
    .withColumn("m_loaded_at_dttm", current_timestamp())
)
```

Keep its existing Delta overwrite. Append a verification cell:

> **[CORE]**
```python
loaded = spark.table(table_name)
expected_count = output.count()
actual_count = loaded.count()
if actual_count == 0 or actual_count != expected_count:
    raise ValueError(f"{table_name}: expected {expected_count}, loaded {actual_count}")
if loaded.select(business_key).distinct().count() != actual_count:
    raise ValueError(f"{table_name}: duplicate business keys after ranking")
display(loaded.groupBy("m_source_dttm", "m_source_file").count())
print(f"Verified {actual_count} rows in {table_name}")
```

**Run:** the complete notebook twice for unchanged Customer input.

**Check:** row counts and business values remain stable. Load timestamps may
change. A key missing only from the latest CSV can remain because older files
are included; do not describe this algorithm as latest-full-extract deletion.

#### D2.8. Supply CustomerAddress, then exercise all five entities

**Change:** obtain the complete address extract from the training input
provider. The generator does **not** create it. Put
`CustomerAdress_<batch timestamp>_core.csv` in the accepted raw batch folder.
It must have all eight D2.5 fields, populated `AddressID`/`CustomerID` keys and
customer references consistent with the accepted Customer data.

**Run:** select each entity in the loader parameter cell and run all its cells,
one entity at a time: Customer, CustomerAdress, Account, DebitCard,
Transaction_Ledger. Set `p_batch_upper_bound` to the accepted folder timestamp
normalized to 14 digits so a later delivery cannot enter during this check.
Then run this separate acceptance cell:

> **[CORE]**
```python
required_targets = {
    "ld_oys_customer": "CustomerID",
    "ld_oys_customeraddress": "AddressID",
    "ld_oys_account": "AccountID",
    "ld_oys_debitcard": "CardID",
    "ld_oys_transaction_ledger": "TransactionID",
}
from pyspark.sql import functions as F

for name, key in required_targets.items():
    current = spark.table(name)
    count = current.count()
    invalid_keys = current.filter(
        F.col(key).isNull() | (F.trim(F.col(key)) == "")
    ).count()
    if count == 0 or invalid_keys or current.select(key).distinct().count() != count:
        raise ValueError(f"{name}: empty table, invalid key or duplicate key")
    print(f"{name}: {count} rows")
```

**Check:** five nonempty, unique-key Delta tables exist. If the address source
is missing, stop here; neither a generated empty address table nor disabling
the address model satisfies the Day 2 gate. Pipeline automation comes on Day 6,
after these manual inputs and outputs work.

### Code Day 3. Make dbt connect, then register and inspect sources

#### D3.1. Establish one local interpreter before invoking dbt

**Change:** in PowerShell at the repository root, create a virtual environment
if one does not already exist. Reuse an existing compatible project environment;
do not overwrite it. These dependency constraints match the checked-in runner.

> **[CORE]**
```powershell
python -m venv .venv
if ($LASTEXITCODE -ne 0) { throw "Virtual environment creation failed" }
.\.venv\Scripts\python.exe -m pip install "dbt-fabric==1.11.1" "dbt-core<1.12"
if ($LASTEXITCODE -ne 0) { throw "dbt installation failed" }
.\.venv\Scripts\python.exe -m pip check
if ($LASTEXITCODE -ne 0) { throw "Dependency check failed" }
.\.venv\Scripts\dbt.exe --version
```

**Run:** these commands once. For the later examples, activate the environment
and enter the existing project; do not run `dbt init` over this checkout.

> **[CORE]**
```powershell
.\.venv\Scripts\Activate.ps1
Set-Location .\dbt_oyster_path
```

**Check:** `dbt --version` resolves to the same environment. If activation is
blocked, use `..\.venv\Scripts\dbt.exe` instead of `dbt` in subsequent commands;
changing the machine's execution policy is not required.

#### D3.2. Connect first; do not debug authentication through a model

**Change:** use the existing [profile](../profiles.yml). In the same terminal,
replace the endpoint and Warehouse values below with the approved **development**
resources. Create/confirm the empty training Warehouse in Fabric before this
step; the runner and a pipeline name containing "create" do not provision it.

> **[CORE]**
```powershell
$env:DBT_SERVER = "<development Warehouse SQL endpoint hostname>"
$env:DBT_DATABASE = "<empty development Warehouse name>"
$env:DBT_SOURCE_DATABASE = "lh_oyster_path"
$env:DBT_ADDRESS_TABLE = "ld_oys_customeraddress"
$env:DBT_TARGET = "dev"
$DbtVars = '{include_address: true}'
dbt debug --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw "Stop: dbt cannot connect to the development Warehouse" }
```

**Run:** authenticate with the organization's approved CLI sign-in process
before `dbt debug`. The identity needs Warehouse write access and read access
to the Lakehouse SQL endpoint; ODBC Driver 18 must be installed.

**Check:** a successful connection test. Environment variables apply only to
this terminal; re-establish them in a new terminal. Every build/show/test below
uses `$DbtVars` because CustomerAddress is part of this learning path.

#### D3.3. Register physical sources before adding transformations

**Change:** inspect
[src_landing_delta_core.yml](../models/000_source/src_landing_delta_core.yml).
In a new learning project, add this file; in this checkout, preserve its
existing definitions. This is the complete minimal five-source registration:

> **[CORE]**
```yaml
version: 2
sources:
  - name: landing_delta_core
    database: "{{ env_var('DBT_SOURCE_DATABASE', 'lh_oyster_path') }}"
    schema: dbo
    tables:
      - name: customer
        identifier: ld_oys_customer
      - name: customeraddress
        identifier: "{{ env_var('DBT_ADDRESS_TABLE', 'ld_oys_customeraddress') }}"
        config:
          enabled: "{{ var('include_address', false) }}"
      - name: account
        identifier: ld_oys_account
      - name: debitcard
        identifier: ld_oys_debitcard
      - name: transaction
        identifier: ld_oys_transaction_ledger
```

**Run:** parse first, without creating any model.

> **[CORE]**
```powershell
dbt parse --profiles-dir . --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: source/project parsing failed" }
dbt ls --profiles-dir . --resource-type source --vars $DbtVars
```

**Check:** all five sources are enabled. A parse proves configuration, not
physical table existence, current rows, or endpoint freshness.

#### D3.4. Prove SQL visibility before adding Bronze

**Change:** none to models. Refresh the Lakehouse SQL analytics endpoint
metadata after Landing writes using the supported Fabric endpoint refresh
operation. The current [runner](../../fabric-artifacts/notebooks/nb_run_dbt.Notebook/notebook-content.py)
implements the automated gate; D6.5 extends its address-table mapping.
Keep `p_require_metadata_refresh=1` for the eventual pipeline. A refresh with
`NotRun`, failure or a missing per-table result is **not** acceptance.

**Run:** after refresh, inspect the SQL-side rows via the registered sources:

> **[CORE]**
```powershell
$sourceCheck = @'
select 'customer' as entity, count_big(*) as row_count from {{ source('landing_delta_core', 'customer') }}
union all select 'customeraddress', count_big(*) from {{ source('landing_delta_core', 'customeraddress') }}
union all select 'account', count_big(*) from {{ source('landing_delta_core', 'account') }}
union all select 'debitcard', count_big(*) from {{ source('landing_delta_core', 'debitcard') }}
union all select 'transaction', count_big(*) from {{ source('landing_delta_core', 'transaction') }}
'@
dbt show --profiles-dir . --inline $sourceCheck --limit 5 --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: Landing sources are not queryable through SQL" }
```

**Check:** compare each SQL count with the Spark counts recorded in D2.8.
Also compare a known business value and the latest `m_source_dttm`/source
filename for the selected batch. An unchanged count alone cannot detect an
old batch with changed attributes. Do not use a fixed sleep or a successful
`dbt parse` as a substitute for synchronization.

### Code Day 4. Build one Bronze model, then introduce history

#### D4.1. Start with a source projection, not a snapshot framework

**Change:** inspect [b_oys_customer.sql](../models/010_bronze/b_oys_customer.sql).
In a fresh training project, start that model with the following query. In
this existing checkout, use it as an inline probe instead of removing the
model's already-required output columns.

> **[CORE]**
```sql
SELECT
    [CustomerID],
    [FirstName],
    [LastName]
FROM {{ source('landing_delta_core', 'customer') }}
```

**Run:** from the same Day 3 PowerShell terminal:

> **[CORE]**
```powershell
dbt show --profiles-dir . --inline "select CustomerID, FirstName, LastName from {{ source('landing_delta_core', 'customer') }}" --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: Customer source projection failed" }
```

**Check:** this is the SQL-side version of the original file read. Keep its
row count and a sample customer for the next projection; no history exists yet.

#### D4.2. Add types and business names, then invocation metadata

**Change:** in the training model, first replace the three select expressions
with the following. Do not silently use `TRY_CAST` to turn a bad key into NULL.

> **[CORE]**
```sql
    CAST([CustomerID] AS INT) AS [customer_id],
    TRIM([FirstName]) AS [first_nm],
    TRIM([LastName]) AS [last_nm]
```

**Run:** `dbt run --profiles-dir . --select b_oys_customer --vars $DbtVars`.
Use `run`, not the whole-project `build`, while the model is incomplete.

**Check:** one row per integer customer key, with the expected trimmed names.
Only after that succeeds, replace the training file with the complete model:

> **[CORE]**
```sql
{{ config(materialized='table') }}

SELECT
    CAST([CustomerID] AS INT) AS [customer_id],
    TRIM([FirstName]) AS [first_nm],
    TRIM([LastName]) AS [last_nm],
    CAST('{{ invocation_id }}' AS VARCHAR(36)) AS [batch_id],
    CAST(GETDATE() AS DATETIME2(6)) AS [ingested_dttm]
FROM {{ source('landing_delta_core', 'customer') }}
```

**Run:** rerun only `b_oys_customer`, then inspect its output:

> **[CORE]**
```powershell
dbt run --profiles-dir . --select b_oys_customer --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: Customer Bronze build failed" }
dbt show --profiles-dir . --inline "select customer_id, first_nm, last_nm, batch_id, ingested_dttm from {{ ref('b_oys_customer') }}" --vars $DbtVars
```

**Check:** business values match the previous step. `batch_id` is the dbt
invocation ID, not the raw batch timestamp. A repeated model run can change
`batch_id` and `ingested_dttm` without a business change.

#### D4.3. Add key tests before extending the graph

**Change:** in a fresh project, add this customer entry under `models:` in
[core_schema.yml](../models/core_schema.yml). In this checkout it already
exists: inspect it instead of creating a second YAML declaration.

> **[CORE]**
```yaml
version: 2
models:
  - name: b_oys_customer
    data_tests:
      - unique:
          arguments:
            column_name: "[customer_id]"
    columns:
      - name: customer_id
        data_tests: [not_null]
```

**Run:** build/test only the accepted customer model.

> **[CORE]**
```powershell
dbt build --profiles-dir . --select b_oys_customer --indirect-selection cautious --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: Customer model/key acceptance failed" }
```

**Check:** key tests pass against persisted output. The Landing guard and dbt
test protect different boundaries; keep both.

Now inspect the other checked-in [Bronze models](../models/010_bronze).
They repeat the same source/projection/metadata pattern, not a new framework.
For example, the transaction projection introduces decimal and timestamp types:

> **[CORE]**
```sql
{{ config(materialized='table') }}

SELECT
    CAST([TransactionID] AS INT) AS [transaction_id],
    CAST([AccountID] AS INT) AS [account_id],
    CAST([Amount] AS DECIMAL(18, 4)) AS [transaction_amt],
    CAST([Timestamp] AS DATETIME2(6)) AS [transaction_dttm],
    CAST('{{ invocation_id }}' AS VARCHAR(36)) AS [batch_id],
    CAST(GETDATE() AS DATETIME2(6)) AS [ingested_dttm]
FROM {{ source('landing_delta_core', 'transaction') }}
```

**Run:** after inspecting/accepting each source-specific mapping, build all
five Bronze tables and their key/relationship tests:

> **[CORE]**
```powershell
dbt build --profiles-dir . --select path:models/010_bronze --indirect-selection cautious --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: Bronze table acceptance failed" }
```

**Check:** address keys/types match its supplied CSV. Do not add a required
`IsActive` column to DebitCard: it is not in the current generator/loader contract.
The current transaction model is a full current-state table, **not** an
append-only incremental ledger.

#### D4.4. Add one customer snapshot only after the current table works

**Change:** in a fresh Warehouse, add/compare
[b_oys_customer_history.sql](../snapshots/b_oys_customer_history.sql).
This is the complete initial snapshot; use the repository's validity-column
names from the beginning instead of renaming an existing snapshot later.

> **[CORE]**
```sql
{% snapshot b_oys_customer_history %}
{{ config(
    target_database=var('target_snapshot_db'),
    target_schema='core_bronze',
    unique_key='customer_id',
    strategy='check',
    check_cols=['first_nm', 'last_nm'],
    hard_deletes='invalidate',
    snapshot_meta_column_names={
        'dbt_valid_from': 'm_valid_from_dttm',
        'dbt_valid_to': 'm_valid_to_dttm',
        'dbt_scd_id': 'm_scd_id',
        'dbt_updated_at': 'm_update_at_dttm'
    },
    dbt_valid_to_current="CAST('9999-12-31 00:00:00' AS DATETIME2(6))"
) }}
SELECT customer_id, first_nm, last_nm, batch_id, ingested_dttm
FROM {{ ref('b_oys_customer') }}
{% endsnapshot %}
```

**Run:** create the first observed history version.

> **[CORE]**
```powershell
dbt snapshot --profiles-dir . --select b_oys_customer_history --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: Customer snapshot failed" }
dbt show --profiles-dir . --inline "select top (10) customer_id, first_nm, last_nm, m_scd_id, m_valid_from_dttm, m_valid_to_dttm from {{ ref('b_oys_customer_history') }} order by customer_id, m_valid_from_dttm" --vars $DbtVars
```

**Check:** each source customer has one current row ending at the 9999
sentinel. Snapshot times are Warehouse observation times; they do not
reconstruct changes that happened before the first snapshot run.

#### D4.5. Prove an unchanged rerun before simulating a change

**Change:** add `tests/tutorial_customer_current_version.sql` in the training
project. A dbt singular test returns **violations**, not a success row.

> **[CORE]**
```sql
SELECT c.customer_id
FROM {{ ref('b_oys_customer') }} AS c
LEFT JOIN {{ ref('b_oys_customer_history') }} AS h
    ON h.customer_id = c.customer_id
    AND h.m_valid_to_dttm = CAST('9999-12-31 00:00:00' AS DATETIME2(6))
GROUP BY c.customer_id
HAVING COUNT(h.m_scd_id) <> 1
```

**Run:** record the total history version count, rebuild the unchanged model,
then rerun its snapshot and test:

> **[CORE]**
```powershell
dbt show --profiles-dir . --inline "select count_big(*) as version_count from {{ ref('b_oys_customer_history') }}" --vars $DbtVars
dbt run --profiles-dir . --select b_oys_customer --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: repeat Customer model run failed" }
dbt snapshot --profiles-dir . --select b_oys_customer_history --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: repeat Customer snapshot failed" }
dbt test --profiles-dir . --select tutorial_customer_current_version --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: current-version test failed" }
dbt show --profiles-dir . --inline "select count_big(*) as version_count from {{ ref('b_oys_customer_history') }}" --vars $DbtVars
```

**Check:** the version count is unchanged even though ingestion metadata can
change. Only `first_nm`/`last_nm` participate in this snapshot's change check.

Before introducing a changed delivery, initialize the remaining checked-in
snapshots against the **same accepted baseline**:

> **[CORE]**
```powershell
dbt snapshot --profiles-dir . --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: baseline history graph initialization failed" }
```

This includes the address/account/card/transaction histories and the dependent
`ldh_oys_customer`/`ldh_oys_debitcard` business snapshots. Creating those only
after the changed delivery would lose their baseline observation.

#### D4.6. Introduce a real input change, then expand history

**Change:** record the current customer-1 surname and distinct transaction
count. In a separate Fabric driver notebook attached to the development
Lakehouse, invoke the unchanged supplied generator with its existing inputs.
Use the **same customer count** as the baseline; the defaults below assume 83.

> **[CORE]**
```python
notebookutils.notebook.run(
    "nb_generate_deterministic_sample_data",
    600,
    {"num_customers": 83, "p_simulate_changes": 1},
)
```

**Run:** inspect the new delivery, obtain its matching complete address
extract, and rerun the accepted D2 loader for all five entities with the new
upper bound. Repeat D3.4's SQL metadata refresh and visibility checks.
Do not invoke dbt while only some entities have been loaded.
Then run:

> **[CORE]**
```powershell
dbt build --profiles-dir . --select path:models/010_bronze --indirect-selection cautious --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: changed Bronze input failed acceptance" }
dbt snapshot --profiles-dir . --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: Bronze/business-history snapshots failed" }
dbt test --profiles-dir . --select tutorial_customer_current_version --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: changed Customer current-version check failed" }
dbt show --profiles-dir . --inline "select top (10) customer_id, last_nm, m_valid_from_dttm, m_valid_to_dttm from {{ ref('b_oys_customer_history') }} where customer_id = 1 order by m_valid_from_dttm" --vars $DbtVars
dbt show --profiles-dir . --inline "select count_big(distinct transaction_id) as transaction_count from {{ ref('b_oys_transaction') }}" --vars $DbtVars
```

**Check:** in a fresh baseline-then-change experiment, customer 1 has one closed
and one current version, and seven new transaction IDs are present. The closed
customer version ends where the new version begins. Repeating the same changed
delivery must add no further history version or transaction ID.

The unrestricted snapshot command also updates the other checked-in histories,
then `ldh_oys_customer`/`ldh_oys_debitcard` in dependency order. The customer
business snapshot incorporates formatted permanent/mailing/billing addresses
when `$DbtVars` enables the supplied address source. This step is necessary
before Silver; a customer-only Bronze snapshot is not the whole Silver input.
Do not return the generator to baseline and describe the resulting surname
reversion as "no change"; it is another observed change.

### Code Day 5. Build Silver from inspectable joins

#### D5.1. Inspect history before deriving a surrogate key

**Change:** no dimension write yet. In PowerShell, inspect the business
snapshot produced at the end of Day 4:

> **[CORE]**
```powershell
$customerHistory = @'
select top (10) customer_id, first_nm, last_nm,
       permanent_address, mailing_address, billing_address,
       m_valid_from_dttm, m_valid_to_dttm
from {{ ref('ldh_oys_customer') }}
order by customer_id, m_valid_from_dttm
'@
dbt show --profiles-dir . --inline $customerHistory --limit 10 --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: customer business history is not available" }
```

**Check:** the input grain is customer/version, not one row per customer.
A changed address can create a version without a changed name.

#### D5.2. Add validity intervals, then hash the version identity

**Change:** replace the inspection query with the following diagnostic query.
This isolates the two transformations used by
[s_dim_customer.sql](../models/020_silver/s_dim_customer.sql); it is not a
replacement for that model's duplicate-version and as-of-address logic.

> **[CORE]**
```powershell
$customerProjection = @'
with versions as (
    select customer_id, first_nm, last_nm,
           cast(m_valid_from_dttm as datetime2(6)) as observed_from,
           cast(m_valid_to_dttm as datetime2(6)) as valid_to_dttm,
           row_number() over (
               partition by customer_id order by m_valid_from_dttm
           ) as version_number
    from {{ ref('ldh_oys_customer') }}
),
intervals as (
    select *,
           case when version_number = 1
                then cast('1900-01-01' as datetime2(6))
                else observed_from end as valid_from_dttm
    from versions
)
select top (10) convert(varchar(64), hashbytes('SHA2_256',
           concat(cast(customer_id as varchar(50)), '|',
                  convert(varchar(50), valid_from_dttm, 121))), 2) as s_dim_customer_sk,
       customer_id, first_nm, last_nm, valid_from_dttm, valid_to_dttm
from intervals
order by customer_id, valid_from_dttm
'@
dbt show --profiles-dir . --inline $customerProjection --limit 10 --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: customer interval/key projection failed" }
```

**Run:** first inspect only `versions` by ending the query with
`select * from versions`; next inspect `intervals`; finally run the complete
query above. Each run adds one responsibility, not a new dimension table.

**Check:** the same customer can have different version keys. The first
version starts in 1900 **by demo policy**, not because source history proves
it. Do not backdate later versions. The actual model also resolves duplicate
snapshot starts and, with addresses enabled, looks up address history as of
each customer version rather than attaching today's address to every version.

#### D5.3. Materialize dimensions before joining facts

**Change:** retain the current [Silver models](../models/020_silver), including
their additional history/address handling. In a fresh training project, add
them one at a time in this order; inspect each file's CTEs with the same
inline-query method as D5.2 before materializing it.

**Run:** build customer history first, then the remaining dimensions. The
second selection intentionally includes both account and card: their keys are
compatible, but card does not `ref` the account dimension, so selecting card
alone does not also build/test the account table.

> **[CORE]**
```powershell
dbt build --profiles-dir . --select +s_dim_customer --indirect-selection cautious --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: customer dimension acceptance failed" }
dbt build --profiles-dir . --select +s_dim_card +s_dim_account +s_dim_date --indirect-selection cautious --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: card/account/date dimension acceptance failed" }
```

**Check:** customer/card are versioned; account is current-state. Account
keys hash the account ID alone; customer/card keys identify versions. The date
dimension covers 2015-01-01 through 2035-12-31, not an unbounded calendar.

#### D5.4. Add fact joins one at a time and measure lost rows

**Change:** do not materialize the full star before checking its joins.
Start from the current typed Bronze transactions:

> **[CORE]**
```powershell
dbt show --profiles-dir . --inline "select transaction_id, account_id, transaction_amt, transaction_dttm from {{ ref('b_oys_transaction') }}" --vars $DbtVars
```

Next add the account lookup using a **left join for diagnosis**, and count
unmatched source rows:

> **[CORE]**
```powershell
$accountCoverage = @'
select count_big(*) as source_rows,
       sum(case when a.s_dim_account_sk is null then 1 else 0 end) as missing_account
from {{ ref('b_oys_transaction') }} as t
left join {{ ref('s_dim_account') }} as a on a.account_id = t.account_id
'@
dbt show --profiles-dir . --inline $accountCoverage --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: account coverage query failed" }
```

**Check:** `missing_account` must be zero before using the production inner
join. Do not hide lost transactions by simply inspecting the surviving rows.

Now replace that diagnostic query with the temporal customer lookup:

> **[CORE]**
```powershell
$customerCoverage = @'
select t.transaction_id, count(c.s_dim_customer_sk) as matching_versions
from {{ ref('b_oys_transaction') }} as t
left join {{ ref('s_dim_account') }} as a on a.account_id = t.account_id
left join {{ ref('s_dim_customer') }} as c
    on c.customer_id = a.customer_id
   and t.transaction_dttm >= c.valid_from_dttm
   and t.transaction_dttm < c.valid_to_dttm
group by t.transaction_id
having count(c.s_dim_customer_sk) <> 1
'@
dbt show --profiles-dir . --inline $customerCoverage --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: temporal Customer coverage query failed" }
```

**Check:** no rows: every transaction matches exactly one customer version.
The interval is half-open (`>= from`, `< to`), so a boundary timestamp cannot
match both adjacent versions. An empty violation result is success here.

#### D5.5. Add the optional card, fact key and date key

**Change:** inspect the final projection/join stage in
[s_fct_transaction.sql](../models/020_silver/s_fct_transaction.sql).
After its existing `latest_transactions` CTE deduplicates transaction IDs,
the core projection is:

> **[REFERENCE ONLY]**
```sql
SELECT
    CONVERT(VARCHAR(64), HASHBYTES('SHA2_256',
        CAST(st.transaction_id AS VARCHAR(50))), 2) AS s_fct_transaction_sk,
    COALESCE(dc.s_dim_card_sk, 'UNASSIGNED') AS s_dim_card_sk,
    a.s_dim_account_sk,
    cu.s_dim_customer_sk,
    CONVERT(INT, CONVERT(CHAR(8), st.transaction_dttm, 112)) AS s_dim_date_sk,
    st.transaction_id, st.account_id, st.transaction_amt, st.transaction_dttm
FROM source_transactions AS st
INNER JOIN accounts AS a ON a.account_id = st.account_id
INNER JOIN customer_history AS cu
    ON cu.customer_id = a.customer_id
   AND st.transaction_dttm >= cu.valid_from_dttm
   AND st.transaction_dttm < cu.valid_to_dttm
LEFT JOIN card_history AS dc
    ON dc.account_id = st.account_id
   AND st.transaction_dttm >= dc.valid_from_dttm
   AND st.transaction_dttm < dc.valid_to_dttm
```

The named CTEs are defined in the linked model; this fragment is not standalone
SQL. Keep its existing deterministic deduplication rather than replacing the
model with the fragment.

**Run:** materialize the fact only after the diagnostic joins pass:

> **[CORE]**
```powershell
dbt build --profiles-dir . --select +s_fct_transaction --indirect-selection cautious --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: Silver fact acceptance failed" }
dbt test --profiles-dir . --select account_count_matches_bronze transaction_count_matches_bronze --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: Bronze-to-Silver reconciliation failed" }
```

**Check:** fact keys are unique and relationships pass; row counts reconcile
to distinct Bronze keys. A missing card is `UNASSIGNED`, not an invented
historical card. Overlapping card versions can still multiply a transaction;
the fact uniqueness/count checks must catch that.

### Code Day 6. Develop Gold, then automate the accepted steps

#### D6.1. Add a simple consumer projection before rolling calculations

**Change:** add/compare
[ga_dim_account.sql](../models/030_gold/ga_dim_account.sql).
It is a projection of accepted Silver, not another source ingestion:

> **[CORE]**
```sql
SELECT
    s_dim_account_sk AS ga_dim_account_sk,
    s_dim_customer_sk,
    account_id,
    customer_id,
    current_balance_amt,
    card_id,
    card_tier_nm
FROM {{ ref('s_dim_account') }}
```

**Run:** build the consumer dimension with its dependencies.

> **[CORE]**
```powershell
dbt build --profiles-dir . --select +ga_dim_account --indirect-selection cautious --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: Gold account projection failed" }
```

**Check:** the account key and row count are preserved. Apply the same
projection inspection to `ga_dim_customer` and `g_dim_date`; do not introduce
new surrogate keys just because a table belongs to Gold.

#### D6.2. Calculate daily spend before calculating rolling spend

**Change:** start with a read-only query over the accepted Silver fact.

> **[CORE]**
```powershell
$dailySpend = @'
select s_dim_account_sk,
       cast(transaction_dttm as date) as transaction_dt,
       sum(transaction_amt) as daily_spend_amt
from {{ ref('s_fct_transaction') }}
group by s_dim_account_sk, cast(transaction_dttm as date)
'@
dbt show --profiles-dir . --inline $dailySpend --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: daily-spend aggregation failed" }
```

**Check:** one row per account with transactions on that day. A missing day is
not yet a zero-spend day; calculating a 30-row window directly here would mean
30 **transaction days**, not 30 calendar days.

#### D6.3. Add the calendar spine, then a 30-calendar-day window and tiers

**Change:** replace the daily-only query with the following development probe.
It isolates the arithmetic before adding customer/card lookups and flags in
the actual Gold model.

> **[CORE]**
```powershell
$rollingSpend = @'
with daily as (
    select s_dim_account_sk,
           cast(transaction_dttm as date) as transaction_dt,
           sum(transaction_amt) as daily_spend_amt
    from {{ ref('s_fct_transaction') }}
    group by s_dim_account_sk, cast(transaction_dttm as date)
),
spine as (
    select a.s_dim_account_sk, a.account_id, d.full_dt
    from {{ ref('s_dim_account') }} as a
    cross join {{ ref('s_dim_date') }} as d
    where d.full_dt between dateadd(day, -29, cast('2025-01-01' as date))
                        and cast(getdate() as date)
),
calendar_days as (
    select s.*, coalesce(d.daily_spend_amt, 0) as daily_spend_amt
    from spine as s
    left join daily as d
        on d.s_dim_account_sk = s.s_dim_account_sk
       and d.transaction_dt = s.full_dt
),
rolling as (
    select *,
           sum(daily_spend_amt) over (
               partition by account_id order by full_dt
               rows between 29 preceding and current row
           ) as rolling_30_day_spend_amt
    from calendar_days
)
select top (10) account_id, full_dt, daily_spend_amt, rolling_30_day_spend_amt,
       case when rolling_30_day_spend_amt >= 5000.00 then 'Platinum'
            when rolling_30_day_spend_amt >= 2000.00 then 'Gold'
            else 'Standard' end as calculated_spending_tier_nm
from rolling
where full_dt >= cast('2025-01-01' as date)
order by account_id, full_dt desc
'@
dbt show --profiles-dir . --inline $rollingSpend --limit 10 --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: calendar/rolling-spend projection failed" }
```

**Run:** inspect `spine` first (`select * from spine` as the final select),
then `calendar_days`, then `rolling`, and finally the full tier query.

**Check:** zero-transaction dates exist. Keep the 29 warm-up days until
**after** the window calculation. Check the exact boundaries: 1,999.99 is
Standard, 2,000 is Gold, 4,999.99 is Gold, 5,000 is Platinum. These are demo
thresholds, not an externally verified business policy.

Make those boundary checks executable by adding
`tests/tutorial_gold_tier_boundaries.sql` in the training project:

> **[CORE]**
```sql
WITH boundary_cases AS (
    SELECT CAST(0.00 AS DECIMAL(18, 4)) AS spend_amt, 'Standard' AS expected_tier
    UNION ALL SELECT 1999.99, 'Standard'
    UNION ALL SELECT 2000.00, 'Gold'
    UNION ALL SELECT 4999.99, 'Gold'
    UNION ALL SELECT 5000.00, 'Platinum'
),
classified AS (
    SELECT spend_amt, expected_tier,
        CASE
            WHEN spend_amt >= 5000.00 THEN 'Platinum'
            WHEN spend_amt >= 2000.00 THEN 'Gold'
            ELSE 'Standard'
        END AS actual_tier
    FROM boundary_cases
)
SELECT *
FROM classified
WHERE actual_tier <> expected_tier
```

> **[CORE]**
```powershell
dbt test --profiles-dir . --select tutorial_gold_tier_boundaries --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: spending-tier boundary checks failed" }
```

This tests the threshold arithmetic in isolation. The next step's independent
reconciliation also checks the tiers actually materialized by the Gold model.

#### D6.4. Materialize the complete Gold model and reconcile independently

**Change:** retain/add the complete
[g_fct_periodic_spend_snapshot.sql](../models/030_gold/g_fct_periodic_spend_snapshot.sql),
using the arithmetic just inspected. It additionally projects account/day
keys, customer/card lookups, actual tier and the upgrade/downgrade/alignment
flags. The simplified probe above must not overwrite those capabilities.

**Run:** build the complete Gold graph, then the independent reconciliation:

> **[CORE]**
```powershell
dbt build --profiles-dir . --select +path:models/030_gold --indirect-selection cautious --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: Gold graph acceptance failed" }
dbt test --profiles-dir . --select spend_snapshot_matches_ledger account_count_matches_bronze transaction_count_matches_bronze --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: end-to-end amount/count reconciliation failed" }
```

**Check:** inspect one account/day without using the rolling implementation
to calculate the expected amount:

> **[CORE]**
```powershell
$goldCheck = @'
select top (10) g.account_id, g.snapshot_dt,
       g.rolling_30_day_spend_amt,
       coalesce(sum(t.transaction_amt), 0) as independently_summed_amt
from {{ ref('g_fct_periodic_spend_snapshot') }} as g
left join {{ ref('s_fct_transaction') }} as t
    on t.s_dim_account_sk = g.s_dim_account_sk
   and t.transaction_dttm >= dateadd(day, -29, cast(g.snapshot_dt as datetime2(6)))
   and t.transaction_dttm < dateadd(day, 1, cast(g.snapshot_dt as datetime2(6)))
group by g.account_id, g.snapshot_dt, g.rolling_30_day_spend_amt
order by g.snapshot_dt desc, g.account_id
'@
dbt show --profiles-dir . --inline $goldCheck --limit 10 --vars $DbtVars
if ($LASTEXITCODE -ne 0) { throw "Stop: independent Gold inspection failed" }
```

Both amounts must agree, and the independent singular test must return no
violations. This test reconciles Gold to Silver; the separate count tests are
still needed to detect source rows excluded by Silver joins.

#### D6.5. Automate one accepted notebook call, then all configured entities

**Change:** create the training Landing child in the Fabric designer. Start
with **one Notebook activity** pointing to the accepted extended CSV loader,
not the early training reader. Set its base parameters explicitly:

| Notebook parameter | First manual activity value |
|---|---|
| `p_in_table_name` | `Customer` |
| `p_root_path` | `Files/oyster/landing_raw` |
| `p_load_date` | accepted delivery date, `yyyyMMdd` |
| `p_batch_upper_bound` | accepted delivery upper timestamp, `yyyyMMddHHmmss` |
| `p_debug` | `1` |

**Run:** the activity, then the D2.7 persisted-output check.

**Check:** the activity really overrides the parameter cell. A literal default
Customer value being used successfully does not prove Account overrides work:
repeat the activity once with `p_in_table_name=Account`.

Only then replace the one-activity child with the existing
[config-driven Landing child](../../fabric-artifacts/030_Pipelines/040_Jobs/020_Landing_delta/pl_jb_landing_delta.DataPipeline/pipeline-content.json)
in the development workspace. Add the address row to
[load_config.csv](../../fabric-artifacts/config/oyster_path_core/load_config.csv).
The complete five-entity CSV configuration for this route is:

> **[CORE]**
```csv
source_object_name,is_active,is_active_delta,is_active_delta_incremental,type
Customer,1,1,0,csv
CustomerAdress,1,1,0,csv
Account,1,1,0,csv
DebitCard,1,1,0,csv
Transaction_Ledger,1,1,1,csv
```

Upload that file separately to Lakehouse
`Files/config/oyster_path_core/load_config.csv`; Git sync does not upload
Lakehouse Files. Do not configure CSV and JSON as two competing active ledger
writers. The incremental configuration flag does not turn the current CSV
notebook into an append-only loader.

Wire/review these activities in this order, with **Succeeded** dependencies:

1. `Set Variable v_load_date`: resolve one load date.
2. `lkp_GetLoadConfig`: read the CSV with **First row only = false**.
3. `nb_resolve_landing_batch`: receive the config/date/root and optional folder.
4. `Filter - active tables`: retain active Delta rows.
5. `forEach_FileLoader`: process the filtered items; only after sequential
   testing succeeds, use the checked-in parallel batch count of two.
6. Inside the loop, `Switch_File_Type`: CSV invokes the extended CSV loader;
   JSON is the existing ledger-only alternative; unknown types fail.

The exact expression fields are:

| Activity/property | Expression |
|---|---|
| `v_load_date` | `@if(empty(pipeline().parameters.p_load_date), formatDateTime(convertFromUtc(utcNow(), 'Central Europe Standard Time'), 'yyyyMMdd'), pipeline().parameters.p_load_date)` |
| Resolver `p_load_config_json` | `@string(activity('lkp_GetLoadConfig').output.value)` |
| Resolver `p_batch_folder` | `@pipeline().parameters.p_batch_folder` |
| Resolver and loader `p_load_date` | `@variables('v_load_date')` |
| Filter items | `@activity('lkp_GetLoadConfig').output.value` |
| Filter condition | `@and(equals(item().is_active, '1'), equals(item().is_active_delta, '1'))` |
| ForEach items | `@activity('Filter - active tables').output.Value` |
| Switch expression | `@toLower(trim(string(item().type)))` |
| CSV loader `p_in_table_name` | `@item().source_object_name` |
| CSV loader `p_batch_upper_bound` | `@activity('nb_resolve_landing_batch').output.result.exitValue` |

Use the designer to select the notebooks/connections in the training
workspace; do not copy workspace-specific object IDs from a JSON example.

**Coupled change before dbt automation:** the runner currently derives SQL
refresh names directly from `source_object_name`. In the development
[dbt runner](../../fabric-artifacts/notebooks/nb_run_dbt.Notebook/notebook-content.py),
inside `refresh_landing_metadata`, replace its `tables = sorted({...})`
assignment with the following. Otherwise it refreshes the misspelled
`ld_oys_customeradress` instead of the canonical table written in D2.5.

> **[CORE]**
```python
target_aliases = {"CustomerAdress": "ld_oys_customeraddress"}
tables = sorted({
    target_aliases.get(
        row["source_object_name"],
        "ld_oys_" + row["source_object_name"].lower(),
    )
    for row in rows
    if row["is_active"] == "1" and row["is_active_delta"] == "1"
})
```

**Run:** the whole Landing child, then D2.8's cross-table check and D3.4's SQL
visibility check.

**Check:** five targets, one resolved upper bound, no unknown type or duplicate
active entity. The bound is not a completeness marker or a multi-table
transaction. On partial failure, do not advance to snapshots; repair/replay
the accepted Landing input first.

#### D6.6. Package the accepted dbt project before running it remotely

**Change:** after review, commit the intended training dbt files using the
normal repository process. This step is performed by the learner, not
automatically by this tutorial. Review the diff first and do not stage
credentials, generated `target` output, or unrelated work.
The [packager](../../fabric-artifacts/scripts/package_dbt.py) reads a Git
**commit**, not uncommitted local files.

**Run:** from the local `dbt_oyster_path` directory, create a new archive:

> **[CORE]**
```powershell
$archive = Join-Path $env:TEMP ("oyster-path-core-dbt-" + [guid]::NewGuid().ToString("N") + ".zip")
python ..\fabric-artifacts\scripts\package_dbt.py $archive --revision HEAD
if ($LASTEXITCODE -ne 0) { throw "Stop: dbt packaging failed" }
$archiveHash = (Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash.ToLowerInvariant()
Write-Output "Archive: $archive"
Write-Output "Expected runner SHA-256: $archiveHash"
```

Upload the archive through the approved development deployment process as
`Files/dbt/oyster-path-core-dbt.zip` in the runner's default Lakehouse.
That exact Lakehouse name/path is independent of the unique local filename.
Use the intended project's manifest/commit and record its SHA-256; a successful
local model build does not prove the same version was uploaded.

**Check:** the ZIP root contains `dbt_project.yml` and `profiles.yml`, not an
extra outer project directory. Repackage after a committed model change.
Changing `repo_url` or `branch` on the current runner does **not** deploy it:
the runner extracts the Lakehouse ZIP instead of cloning Git.

#### D6.7. Parameterize the remote Warehouse, then run one dbt model

**Change:** the existing runner exposes `dbt_server`, but not a Warehouse-name
parameter. To keep this training run in the same dedicated Warehouse used
locally, add the following to its **existing parameter cell**, not below it:

> **[CORE]**
```python
dbt_database = globals().get("dbt_database", "")
```

Add a guard next to its existing `if not dbt_server` guard:

> **[CORE]**
```python
if not dbt_database:
    raise ValueError("Set dbt_database to the development Warehouse name.")
```

After the existing `dbt_environment['DBT_SERVER'] = dbt_server` assignment,
add this environment override. It controls both the profile database and
`target_snapshot_db` through the existing `env_var` configuration.

> **[CORE]**
```python
dbt_environment["DBT_DATABASE"] = dbt_database
```

In the development [DW child](../../fabric-artifacts/030_Pipelines/040_Jobs/pl_jb_create_dw.DataPipeline/pipeline-content.json),
set the `run_dbt` Notebook activity's base parameters. The JSON below is the
**parameter-object fragment**, not an entire pipeline definition. Replace the
two angle-bracket values before running. Keep the existing child pipeline
parameters `p_dbt_archive_sha256` (string) and `p_require_metadata_refresh`
(int, default 1); supply D6.6's SHA-256 as the former's run input.

> **[CORE]**
```json
{
  "dbt_server": {
    "value": "<development Warehouse SQL endpoint hostname>",
    "type": "string"
  },
  "dbt_database": {
    "value": "<same development Warehouse name as Day 3>",
    "type": "string"
  },
  "dbt_command": {
    "value": "build",
    "type": "string"
  },
  "dbt_args": {
    "value": "--select b_oys_customer --indirect-selection cautious --vars '{include_address: true}'",
    "type": "string"
  },
  "p_dbt_archive_sha256": {
    "value": {
      "value": "@pipeline().parameters.p_dbt_archive_sha256",
      "type": "Expression"
    },
    "type": "string"
  },
  "p_require_metadata_refresh": {
    "value": {
      "value": "@pipeline().parameters.p_require_metadata_refresh",
      "type": "Expression"
    },
    "type": "int"
  }
}
```

**Run:** the DW child with only the customer selection first. Verify the
notebook's default Lakehouse, execution identity, SQL permissions, the
five-table metadata refresh result, ZIP hash and dbt connection/build output.
The executing pipeline identity is not necessarily the person clicking Run.

**Check:** the remote customer model is in the intended training Warehouse.
A metadata refresh `NotRun` must stop the run; do not set the gate to zero to
get a green demonstration.

Only after that succeeds, replace `dbt_args` with
`--vars '{include_address: true}'` and rerun the child. `dbt_command=build`
now executes the full graph and tests. The address flag must be present
remotely as well as in local `$DbtVars`; a PowerShell variable is not inherited
by the Fabric notebook process.

#### D6.8. Connect two accepted children before expanding the master

**Change:** create a minimal training master with two **Invoke pipeline**
activities: `Load Delta` and `DW create and load`. Set **Wait on completion**
for both and connect Landing **Succeeded** to DW. Expose the Landing
`p_load_date`/`p_batch_folder` and DW archive-hash/metadata-gate parameters.
This first master consumes the complete delivery already accepted on Day 2/4.

**Run:** this two-child master, then repeat the same run without changing raw
files or the ZIP. Inspect Gold and run the D6.4 reconciliation query/tests.

**Check:** stable business row counts/amounts and no extra unchanged snapshot
versions. Observation/load timestamps can change. A successful child launch
without waiting is not an end-to-end acceptance.

Next compare the checked-in
[master](../../fabric-artifacts/030_Pipelines/020_Flows/e316df99-b1e8-b45a-430b-9968433f6858.DataPipeline/pipeline-content.json).
It adds `Generate Data` before Landing and semantic-model refresh after DW.
Add generation only after there is a reliable supply of the matching complete
CustomerAddress file **before Landing starts**; the supplied generator alone
cannot satisfy that dependency. A retained address from an old batch does not
prove the new five-entity delivery is complete.

Semantic-model refresh is a separate extension: add it only after that model
is deployed, its Warehouse binding is verified, and its refresh works
independently. The minimum Day 6 gate is verified Gold, not a refresh activity
pointing at an unverified report/model.

**Six-day completion:** one known raw delivery, five accepted Landing tables,
SQL-visible sources, tested Bronze/history, reconciled Silver/Gold, and a
repeatable success-gated master using the intended committed dbt archive.
Record actual run IDs/results in the training evidence; the presence of these
code examples is not evidence that a live Fabric run has succeeded.

## Current implementation guide

### 1. Generate raw data

The checked-in generator
[nb_generate_deterministic_sample_data](../../fabric-artifacts/notebooks/nb_generate_deterministic_sample_data.Notebook/notebook-content.py)
creates four core CSV files and a nested Transaction_Ledger JSON Lines file
under `Files/oyster/landing_raw/<batch timestamp>`. Names end in `_core.csv`
or `_core.json`. The generator does not produce CustomerAddress.

The [raw child pipeline](../../fabric-artifacts/030_Pipelines/040_Jobs/010_Landing_Raw/pl_jb_landing_raw.DataPipeline/pipeline-content.json)
passes `num_customers` (default 83) and `p_simulate_changes` (default 0).
The master passes the simulation flag through to this child. With the flag
set to 1, the generator changes one customer's surname and adds seven
deterministic transactions; at least two customers are required. Existing
batch directories are not overwritten. Use a separate test environment when
checking history: returning to baseline after a changed snapshot can create
another history version.

### 2. Load Landing Delta

The [Landing pipeline](../../fabric-artifacts/030_Pipelines/040_Jobs/020_Landing_delta/pl_jb_landing_delta.DataPipeline/pipeline-content.json)
reads `Files/config/oyster_path_core/load_config.csv`, resolves a shared upper
batch timestamp, filters active Delta entries, and uses a ForEach/Switch to
dispatch by the trimmed, case-insensitive `type` value. Parallelism is two;
an unknown type fails with `UNKNOWN_FILE_TYPE`. The resolver rejects duplicate
active source object names to prevent competing overwrites.
The [configuration template](../../fabric-artifacts/config/oyster_path_core/load_config.csv)
is in Git, but Lakehouse Files are not deployed by Fabric Git integration:
upload the file separately to the Lakehouse before executing the pipeline.
It sets `p_load_date` from the parameter or the current
Central European date. The CSV and JSON loaders treat it as an inclusive batch
date cutoff and also honor the shared upper bound. An optional `p_batch_folder`
sets that bound explicitly; it does not restrict the load to that one folder.
They rebuild each selected table from all matching raw batches through the
bound. A historical date therefore produces the latest
row per key found in the eligible files, not necessarily a complete source
state at that time; future batches are ignored.

[nb_csv_load_source_to_ld](../../fabric-artifacts/notebooks/nb_csv_load_source_to_ld.Notebook/notebook-content.py)
supports the four core entities. It reads matching CSV files from raw batch
folders through `p_load_date`, validates their required headers and business keys, and overwrites
each Delta table with the latest row per business key. Ordering uses the batch
timestamp, source filename and row number. Required business columns remain
strings in Landing; extra CSV columns are not propagated. This is not a
single-batch, all-entities atomic load. Rows absent from a later file can remain
because older raw files are included.

The separate
[JSON loader](../../fabric-artifacts/notebooks/nb_json_load_source_to_ld.Notebook/notebook-content.py)
supports Transaction_Ledger and is selected only when an active configuration
row has type `json`. It validates `Data.TransactionBatches`, flattens the
nested arrays and writes the same Delta table as the CSV transaction loader.
Select one format for this entity, not both in parallel: both overwrite
`ld_oys_transaction_ledger`. Neither checked-in loader adds an address source
to the core pipeline. The JSON path checks that fields are present and scalar,
but unlike the CSV loader it does not explicitly reject a blank business key.
Its ranking also has no row-number tie-breaker for duplicate transaction IDs
within the same file.

#### CSV implementation contract

| Entity parameter | Business key | Required CSV columns | Output table |
|---|---|---|---|
| `Customer` | `CustomerID` | `CustomerID`, `FirstName`, `LastName` | `ld_oys_customer` |
| `Account` | `AccountID` | `AccountID`, `CustomerID`, `Balance` | `ld_oys_account` |
| `DebitCard` | `CardID` | `CardID`, `AccountID`, `CardTier` | `ld_oys_debitcard` |
| `Transaction_Ledger` | `TransactionID` | `TransactionID`, `AccountID`, `Amount`, `Timestamp` | `ld_oys_transaction_ledger` |

The notebook accepts batch folders named `yyyyMMdd_HHmmss`, `yyyyMMddHHmmss`
or `yyyyMMdd`. It rejects invalid folder timestamps, missing or duplicate
headers, malformed column counts, empty business keys and empty selected
deliveries. It reads UTF-8 (including BOM) and BOM-marked UTF-16. For each
key, the newest batch timestamp wins; source filename and CSV row number break
ties. `m_source_dttm`, `m_source_file`, `m_valid_dt`, `m_company_cd`,
`m_source_system_cd`, `m_table_nm` and `m_loaded_at_dttm` are added before
the overwrite. Since files are collected and parsed on the driver, this is a
small-data implementation, not a scalable ingestion pattern.

For example, the actual ranking and write in the CSV notebook are:

> **[REFERENCE ONLY]**
```python
latest = Window.partitionBy(business_key).orderBy(
    desc("m_source_dttm"), desc("m_source_file"), col("_source_row").cast("long").desc(),
)
# After selecting row_number() == 1 and adding metadata:
output.write.format("delta").option("overwriteSchema", "true").mode("overwrite").saveAsTable(table_name)
```

The shared boundary prevents later-named batches from being selected, but it
does not freeze the file listing, prove every entity was delivered, or prevent
existing files from changing. Entities may still have different latest batch
times, and parallel overwrites are not an atomic multi-table transaction.
Absence from a later delivery does not delete a key present in an older one.

### 3. Configure and run dbt

The project is [dbt_oyster_demo_test_core](../dbt_project.yml), in the
`dbt_oyster_path` directory. [profiles.yml](../profiles.yml) defines a `dev`
Fabric target using CLI authentication, ODBC Driver 18, the `oystr` target
schema, four threads, and `DBT_SERVER` / `DBT_DATABASE` overrides. The only
checked-in target is `dev`; `DBT_TARGET` can select an existing profile output,
but does not create a `prod` output. The default Warehouse is
`dw_oyster_path`; source definitions default to `lh_oyster_path.dbo` and use
`DBT_SOURCE_DATABASE` when overridden. Configure access and sign in using the
organization's approved process before executing commands. These local
commands assume the existing virtual environment is active:

> **[REFERENCE ONLY]**
```powershell
Set-Location dbt_oyster_path
dbt debug --profiles-dir .
dbt parse --profiles-dir .
dbt build --profiles-dir .
```

The source YAML registers Customer, Account, DebitCard, and Transaction Ledger.
The address source, model and history snapshot are disabled by default. Enable
them only after a complete address source is independently landed, by adding
`--vars '{include_address: true}'` to every relevant command; its physical
table can be overridden with `DBT_ADDRESS_TABLE`.

The [source definition](../models/000_source/src_landing_delta_core.yml)
maps dbt source names to physical tables as follows:

| dbt source | Lakehouse SQL endpoint table |
|---|---|
| `source('landing_delta_core', 'customer')` | `ld_oys_customer` |
| `source('landing_delta_core', 'account')` | `ld_oys_account` |
| `source('landing_delta_core', 'debitcard')` | `ld_oys_debitcard` |
| `source('landing_delta_core', 'transaction')` | `ld_oys_transaction_ledger` |
| `source('landing_delta_core', 'customeraddress')` | `ld_oys_customeraddress`, optional |

Use an endpoint and database accessible to the executing identity; a successful
parse alone does not establish that these tables exist or are synchronized.

### 4. Bronze: current state and observed history

The five models in [models/010_bronze](../models/010_bronze) are tables, not
an incremental transaction ledger. They cast the current Landing values and
add the dbt invocation ID and Warehouse observation time. There is one
check-strategy history snapshot per Bronze model in [snapshots](../snapshots),
including `b_oys_transaction_history`; the address pair is optional. Snapshots
invalidate missing keys. They observe changes between successful runs, not
every source change, and their initial run cannot reconstruct earlier history.

The additional `ldh_oys_customer` and `ldh_oys_debitcard` snapshots derive
customer and card histories from current Bronze snapshot versions. When
addresses are enabled, the customer snapshot selects the highest address ID
per customer and type, formats the address and tracks changes to it. When
addresses are disabled, it retains previously observed address values where
the existing snapshot supports them. See the snapshot SQL for its exact rules.

For example, [b_oys_transaction.sql](../models/010_bronze/b_oys_transaction.sql)
casts `Amount` to `DECIMAL(18, 4)` and `Timestamp` to `DATETIME2(6)`, and
sets `batch_id` from `invocation_id` and `ingested_dttm` from `GETDATE()`.
This is a full current-state table, so its dbt invocation ID is not the raw
batch timestamp.

The checked-in [customer snapshot](../snapshots/b_oys_customer_history.sql)
uses this configuration:

> **[REFERENCE ONLY]**
```sql
unique_key='customer_id',
strategy='check',
check_cols=['first_nm', 'last_nm'],
hard_deletes='invalidate',
dbt_valid_to_current="CAST('9999-12-31 00:00:00' AS DATETIME2(6))"
```

The snapshot maps dbt validity and SCD metadata to `m_valid_from_dttm`,
`m_valid_to_dttm`, `m_scd_id` and `m_update_at_dttm`. Invalidation applies
when a key disappears from the snapshot's input; because the Landing loader
retains keys found in older files, omission from just the latest raw file is
not sufficient to make that happen.

### 5. Silver and Gold

The [Silver models](../models/020_silver) contain `s_dim_customer`,
`s_dim_card`, `s_dim_account`, `s_dim_date`, and `s_fct_transaction`. Customer
and card versions use their respective `ldh` snapshots; their first version is
extended back to 1900-01-01 as an explicit demo assumption. The account model
is current-state, not an account SCD2. The transaction fact reads current
Bronze transactions, requires matching account and customer versions, and uses
`UNASSIGNED` when no card version matches. Consequently, unmatched account or
customer records can be excluded; use the count reconciliation tests to detect
this. The date dimension covers 2015-01-01 through 2035-12-31. There is no
separate time dimension or customer/account Unknown member.

The [Gold models](../models/030_gold) contain `ga_dim_customer`,
`ga_dim_account`, `g_dim_date`, and `g_fct_periodic_spend_snapshot`. The last
model produces account/day results from 2025-01-01 through the current date,
subject to the date dimension's 2035-12-31 limit, with 29 preceding warm-up
days for rolling 30-day spend. Its demo thresholds
are 2,000 for Gold and 5,000 for Platinum. The customer lookup uses the last
known version before the end of the snapshot day. These are demo rules, not
verified source-effective history or production policy.

The project configures Bronze, Silver and Gold models as tables using custom
schemas `core_bronze`, `core_silver`, and `core_gold`; the DQ model is a view
and test failures are stored under the configured DQ schema. Actual physical
schema names depend on dbt and adapter schema naming. Generic tests are in
[core_schema.yml](../models/core_schema.yml), and singular reconciliation tests
are in [tests](../tests). To build one layer with its dependencies and avoid
selecting tests whose other parents are outside that graph:

> **[REFERENCE ONLY]**
```powershell
dbt build --profiles-dir . --select +path:models/020_silver --indirect-selection cautious
dbt build --profiles-dir . --select +path:models/030_gold --indirect-selection cautious
```

#### Follow one transaction through the models

1. [b_oys_transaction](../models/010_bronze/b_oys_transaction.sql) reads the
   registered Landing transaction table and casts its four business fields.
2. [s_dim_account](../models/020_silver/s_dim_account.sql) chooses one current
   account row, joins the latest customer and optionally a current card, and
   hashes `account_id` with SHA-256 for the account surrogate key.
3. [s_fct_transaction](../models/020_silver/s_fct_transaction.sql) chooses
   one row per transaction ID, hashes that ID for the fact key and joins
   customer/card versions using `transaction_dttm >= valid_from_dttm` and
   `< valid_to_dttm`. Account and customer joins are inner joins; the card
   join is left outer.
4. [g_fct_periodic_spend_snapshot](../models/030_gold/g_fct_periodic_spend_snapshot.sql)
   aggregates the Silver fact by account and date, joins it to an account/date
   spine, and computes `ROWS BETWEEN 29 PRECEDING AND CURRENT ROW`. The spine
   ensures days with no transactions contribute zero. The model also calculates
   upgrade, low-spend premium anomaly, downgrade and alignment flags.
5. [spend_snapshot_matches_ledger.sql](../tests/spend_snapshot_matches_ledger.sql)
   independently sums Silver transactions for each Gold row from 29 days
   before the snapshot date through the end of the snapshot day and checks
   both the amount and tier. It reconciles to Silver, not directly to raw
   files; run the Bronze-to-Silver count test as well.

The daily spine is crossed with current accounts. Multiple simultaneously
matching card versions can multiply a daily row, so the intended account/day
grain and the resulting tests must be checked against actual source history.
Gold does not reconstruct accounts that are no longer in the current account
model.

#### Data checks in the repository

[core_schema.yml](../models/core_schema.yml) declares, among other checks,
unique/not-null keys, Bronze relationships, allowed card tiers, and Silver
surrogate-key relationships. The singular tests
[account_count_matches_bronze](../tests/account_count_matches_bronze.sql) and
[transaction_count_matches_bronze](../tests/transaction_count_matches_bronze.sql)
compare distinct Bronze business keys with Silver row counts. The
[DQ view](../models/050_dq/fail_transactions_without_accountid.sql) is a
separate diagnostic model. Tests report violations; they do not prove that the
generator, Landing pipeline, or Fabric deployment has run successfully.

### 6. Pipeline and reporting artifacts

The checked-in [master pipeline](../../fabric-artifacts/030_Pipelines/020_Flows/e316df99-b1e8-b45a-430b-9968433f6858.DataPipeline/pipeline-content.json)
orders Generate Data, Load Delta, DW create and load, and semantic-model
refresh on success. The [DW child](../../fabric-artifacts/030_Pipelines/040_Jobs/pl_jb_create_dw.DataPipeline/pipeline-content.json)
calls [nb_run_dbt](../../fabric-artifacts/notebooks/nb_run_dbt.Notebook/notebook-content.py),
which extracts `/lakehouse/default/Files/dbt/oyster-path-core-dbt.zip`,
creates an isolated dbt environment and executes the configured build using
the notebook identity's SQL token. The ZIP must be provisioned separately:
the execution is not automatically a build of this repository's
`dbt_oyster_path` directory. Despite the runner's Git-related parameter names,
the current implementation extracts the ZIP rather than cloning the repository.
The SQL endpoint metadata refresh gate defaults to enabled
(`p_require_metadata_refresh=1`), requesting a refresh for the active Landing
tables before dbt runs. Setting `p_require_metadata_refresh=0` on the master or
DW child disables the gate; the runner warns that Landing freshness is not
verified. The enabled gate
requires `Success` for each table; missing, failed or `NotRun` results stop the
build. A live test returned `NotRun` for all four tables; this does not prove
freshness, so enabling the gate may stop a run even when tables already exist.
The execution identity needs at least Contributor access and the Fabric API
permissions for metadata refresh. Even a successful refresh is not an immutable
snapshot: concurrent writers can still change tables. Never put credentials in
the tutorial or source control.

To package the committed repository dbt project for deployment, run:

> **[REFERENCE ONLY]**
```powershell
python fabric-artifacts\scripts\package_dbt.py C:\temp\oyster-path-core-dbt.zip --revision HEAD
```

The destination must not already exist. The script packages committed dbt
files from the selected Git revision, not uncommitted edits, and records the
commit in the ZIP manifest. Record the printed SHA-256, upload the ZIP
separately to `Files/dbt/oyster-path-core-dbt.zip`, and pass the digest as
`p_dbt_archive_sha256` to the master pipeline. A mismatch fails before
extraction. The parameter defaults to empty for compatibility with existing
deployments; in that case the runner logs the digest but does not verify it
against an independently supplied value. Legacy ZIPs without a manifest still
run but cannot report their source commit.

The master accepts `p_load_date` as `yyyyMMdd`, resolves its empty default once
to the current Central European date, and passes the result to the Landing
child. The generator still creates a new batch at the current time; supplying
a historical load date does not backdate that batch, so it will be excluded
when its date is later than the cutoff. The dbt runner is not given a separate
business-date parameter by this pipeline.

The repository contains a [report definition](../../fabric-artifacts/rpt_oyster_core.Report/definition.pbir)
and [semantic model definition](../../fabric-artifacts/sm_reporting.SemanticModel/definition.pbism),
as well as a semantic-model refresh pipeline. Their presence in source control
does not prove deployment, connections, refresh success or current live data.
Pipeline and artifact identifiers, the Lakehouse ZIP, source data, permissions,
and the refresh connection must be verified in the target Fabric workspace.

### 7. Hands-on: row-level security for account reporting

This exercise applies RLS to the existing account-spend semantic model. The
model contains `ga_dim_account` and `g_fct_periodic_spend_snapshot`, joined by
`AccountSK`. It has no region or user-to-account access table, so the first
version splits accounts by the parity of `AccountID`. This is a demonstration
rule only; do not use it as a production authorization policy.

#### Prerequisites

- A development copy of the `sm_reporting` semantic model and its report in an
  authorized Fabric workspace, or an editable local copy opened in Power BI
  Desktop.
- Permission to edit the semantic model and publish the development copy.
- Two test identities that can be assigned to semantic-model roles. Use
  organization-approved test accounts; do not put real user details in source
  control.

The checked-in definitions are not proof that the model is deployed or
connected. Verify the workspace, source binding and a successful refresh before
starting. Keep this exercise in development until the role behavior and user
assignments have been tested.

#### Create and test static roles

1. Open the development semantic model. Confirm that `ga_dim_account[AccountID]`
  and the `g_fct_periodic_spend_snapshot` measures are available.
2. In the report, create a temporary page with a table visual containing
  `ga_dim_account[AccountID]`, `ga_dim_account[CardTier]`, and the `[Total
  Spend]` measure. Add `[Total Accounts]` as a card. Use account fields only
  for this exercise.
3. Open **Manage roles** in the semantic-model editor and create a role named
  `RLS_Even_Accounts`.
4. Add a table filter to `ga_dim_account` with this DAX expression:

  ```DAX
  MOD ( 'ga_dim_account'[AccountID], 2 ) = 0
  ```

5. Create a second role named `RLS_Odd_Accounts` with this filter:

  ```DAX
  MOD ( 'ga_dim_account'[AccountID], 2 ) = 1
  ```

6. Save the model. Use **View as** to test each role. The table visual should
  show only even or odd account IDs, respectively, and the spend measures
  should change with the visible accounts. Check that the two account sets do
  not overlap and together cover the unfiltered account set.
7. Publish the development model. In the Fabric or Power BI service, open the
  semantic model's security settings and assign one test identity to each
  role. Test using those identities, not only **View as**.
8. Give report consumers Viewer access through the workspace or an app. RLS is
  not enforced for workspace Admin, Member or Contributor roles. Confirm that
  each test identity sees only its expected accounts in the published report.
9. Review every report page and any export or drill-through workflow in scope.
  This model also contains a customer dimension that is not filtered by the
  account relationship in the reverse direction. Do not expose customer
  dimension fields under this account-only rule; customer-level restrictions
  need their own tested security rule or a model designed for that purpose.
10. Remove the test role assignments and temporary report page when the
   exercise is complete, or keep them only in the isolated training workspace.

#### Optional extension: dynamic user-to-account access

Replace the parity demonstration with an access table maintained in a secured
source, for example `rls_account_access` with `user_principal_name` and
`account_id` columns. Add that table to the semantic model, populate it with
approved test identities and account IDs, then apply this filter to
`ga_dim_account` in a role named `RLS_User_Accounts`:

> **[OPTIONAL EXTENSION]**
```DAX
CONTAINS (
   rls_account_access,
   rls_account_access[user_principal_name], USERPRINCIPALNAME (),
   rls_account_access[account_id], 'ga_dim_account'[AccountID]
)
```

Match the stored identity to the value returned by `USERPRINCIPALNAME()` in
the target service, and verify that users with no matching access-table rows
see no accounts. Keep the access table restricted to model administrators; do
not treat hidden report fields or visual filters as security controls. If the
report needs customer-level access, extend and test the security design for
both account and customer fields before publishing it to consumers.

### Verification boundary

Local `dbt parse` and node selection check project configuration and lineage;
they do not execute SQL or prove a Fabric build, historical row counts, report
bindings, refresh, or pipeline success. In the workspace, the master run
`2d754d4d-f72f-4f0e-bcca-267d865a8b3d` and its raw, Delta, DW and semantic
refresh children completed on 2026-12-07 with the default CSV configuration
and `p_simulate_changes=0`. This establishes activity completion, not data
freshness or correctness of every output. The live JSON route, unknown-type
failure, historical replay and change simulation were not exercised in that
run. Independently verify endpoint freshness, output data and those branches in
an isolated environment before release.

---

## Detailed learning path

This is the tutorial's topic-by-topic teaching path, following the six-day
outline above. It combines the business context, implementation exercises,
design alternatives, and recorded development evidence. Some iterations
describe earlier or proposed designs, including a latest-batch loader, an
incremental ledger, separate staging, account SCD2, and a time dimension; they
are included to explain the decisions, not to imply that those designs are in
the current dbt graph. Use each section's **Current code** notes and the
implementation guide above to distinguish shipped behavior from a learning
exercise. Historical commands and run results are evidence from their stated
environment and date, not instructions or acceptance results for a fresh run.

This guide establishes the data model and Fabric prerequisites, follows Day 3
extraction, then reconstructs our development from dbt setup to the current
Bronze implementation. It is a teaching sequence, not a verbatim transcript:
each iteration introduces one idea, explains its purpose, shows the code, and
gives an acceptance check. Applying the same pattern to all tables counts as
one iteration, not five.

**Scope:** raw-file generation and extraction orchestration, Fabric Lakehouse
landing tables, and the iterative development of the Warehouse layers. The
current dbt project uses Bronze, Silver, and Gold model folders; Silver reads
Bronze models and snapshots directly. Bronze models rebuild current-state
tables and have corresponding history snapshots, including the transaction
snapshot; the address model and snapshot are optional. The historical
development steps below include earlier designs, including an incremental
ledger, and run results which do not establish the current implementation's
status.

**Deployment:** verify the current project configuration and run the complete
ordered build and tests in the intended Fabric environment before publishing.
Historical results below do not validate the current implementation.

**Recorded development snapshot (November 2026):** the development stack
was built and tested end to end at that time. Landing
holds the complete `2026-11-18 09:33:59` batch, loaded by the master pipeline
in Iteration 63 (102 customers, 194 addresses, 102 accounts, 102 debit cards,
4,840 transactions). The Warehouse layers were built from the
identical-content `2026-11-17 08:00:03` batch. The dbt orchestration in
Iteration 64 completed all 233 nodes successfully. Upstream checks passed
27/27, the Silver build 129/129, and the Gold build 72/72. All 4,840
transactions resolve to account and customer versions under the initial-load
history policy (Iteration 56). The Gold daily snapshot covers 2026-10-09 to
2026-11-09 with 102 accounts per day and reconciles exactly with an
independent recalculation from Silver. The semantic model and report are
designed (Iteration 60) but not yet created in that historical run.
Orchestration O1-O4 was implemented and tested; retry/notification handling
and scheduling remain follow-up work. The current master export includes a
semantic-model refresh activity, but its destination, connection, and actual
execution need separate verification. Production builds have not been run.

### How to work through the detailed lessons

Each iteration is one development step. Read its **Goal**, **Reason and
need**, and **When and why used** before changing anything. Then apply the
change, run its acceptance check, and stop if the result differs from the
expectation. Keep a working version before introducing the next responsibility.

Follow the document from top to bottom, not by sorting the historical
iteration numbers. Those labels are retained so existing references and run
evidence remain traceable. The development path is:

| Stage | Develop and check | Pipeline milestone |
|---|---|---|
| Model and provision | Agree entities, keys, environments, and layer boundaries | No orchestration yet |
| Generate raw files | Run the existing generator and inspect one delivery; do not develop its notebook | Reuse the existing generator pipeline/activity where applicable; no generator-development exercise |
| Load Landing | Read one entity, write and verify Delta, then parameterize, validate, and generalize | Create and test the Landing child pipeline after the manual loader passes (L1-L2) |
| Establish dbt | Environment, project, connection, schema naming | Keep dbt commands manual while their behavior is being developed |
| Describe sources | Register tables only, then fields/descriptions, then types, then tests | The Landing child supplies these physical tables; source YAML does not create them |
| Preserve Bronze history | Current-state tables, check-strategy snapshots, and tests | Prove baseline and repeat runs before scheduling writes |
| Derive Silver and Gold | Dimensions, transaction fact, and consumer projections | Continue using tested manual acceptance commands |
| Operationalize | Reconcile the build, configure serial execution, wrap dbt in a notebook | Add the DW child and master only after their dependencies pass (O1-O4) |
| Consume and release | Validate semantic measures, report, PR checks, stage bindings, approvals | Semantic refresh and production automation remain explicitly gated follow-ups |

The source-registration sequence is intentionally incremental: create the
Landing source YAML with table names only in Iteration 10; add fields and
descriptions in 11; document types in 12; add key, batch, and freshness
checks in 19-21. Use the same pattern for later models: define the grain,
implement the smallest useful transformation, add its tests, then execute it.

**Fresh build versus existing development environment:** the repository
already contains the finished source files. Reconstruct intermediate versions
only in an isolated learning branch/workspace. Iterations 52 and 54-57 include
historical failures and repairs: inspect the stated condition first and skip
a repair that does not apply. In particular, do not drop a correctly built
ledger to reproduce an old schema problem. Recorded counts and timestamps
are historical evidence, not expected freshness values for a new run.

1. Make only the change described by the current iteration.
2. Read its reason and decision point before proceeding.
3. Perform its check and stop on failure.
4. Continue only when you understand the result.

The project already contains the final implementations. Early snippets show
intermediate states for learning; do not overwrite final files with them.
Code blocks labelled as additions belong under the indicated YAML parent,
not at the document root.

For the team workflow from feature branch to production, see
[Part XII: CI/CD with Azure DevOps and Fabric](#part-xii-cicd-with-azure-devops-and-fabric).

## Using this project for a mixed-audience training

The audience includes data engineers, software developers, credit-risk
modellers, and people with SQL or software-engineering experience. Treat the
project as one shared case study, not as a separate tool tutorial for each
role. If possible, form mixed groups and rotate responsibilities: interpret
the business question, inspect the data contract, implement or review a
transformation, and explain the result. Participants with more Git or Fabric
experience can support the group as reviewers without taking over the
implementation.

The training brief describes an on-premises SQL Server estate and a planned
migration to Microsoft Fabric. This repository demonstrates Fabric using
generated sample files; it does not connect to a real SQL Server, reproduce
the bank's existing SSIS packages, or perform a production migration. Make
that boundary explicit. Use the existing flow to discuss how familiar
responsibilities map to the target platform: ingestion and file handling,
Lakehouse and Warehouse storage, SQL/dbt transformations, Python/PySpark
processing, and pipeline orchestration. Compare SSIS, ADF, or Airflow with
Fabric only at the level of concepts and design choices; do not imply that
their features or operational requirements are interchangeable.

### A learning path through the case

| Training focus | Use this project to explore | Questions to ask participants |
|---|---|---|
| From source data to analytics | Follow the destination flow below and the extraction, Landing, dbt, and orchestration parts. | What must be preserved when data arrives from different systems? Which assumptions belong at ingestion, and which belong in the analytical model? |
| Data modelling and quality | Start with Iteration P1, then examine Landing contracts, typed Silver staging, dbt tests, and the end-to-end checks. | What is the grain of each table? Which keys and relationships must hold? What should happen when a required column, key, or batch is invalid? |
| SQL, Python, and dbt | Compare the Spark loader's file/schema validation with the SQL transformations, dbt models, tests, and dependencies. | Is this operation primarily file-oriented processing, relational modelling, or orchestration? Where should its logic live, and how can the next person verify it? |
| History and transaction analysis | Contrast the SCD2 snapshots for changing customer/account/card attributes with the append-only transaction ledger and the Silver star. | Why do transactions and changing descriptive attributes need different treatment? Which historical version should a transaction join to? |
| Git and collaboration | Use a small documentation or test-description change to practise branch, commit, pull request, and review alongside the project work. | Can a reviewer understand what changed, why it changed, and what evidence shows it still works? |
| Business consumption | Use the Gold account-tier daily snapshot and the semantic-model design discussion as a reporting brief. | What business question does each measure answer? What limitations should be visible to a stakeholder? |

Participants report an overall proficiency of about 3/5, but Git familiarity
varies substantially. Begin with a short check of SQL, Python, and Git
experience, then keep one required path for everyone and offer stretch tasks
for faster groups. For example, everyone can trace a key and run an existing
test; participants ready for more can add a focused test, inspect model
dependencies, or explain a historical join. Avoid spending the shared session
on Python syntax basics when the more relevant learning is how PySpark fits
beside SQL and dbt in a Fabric workflow.

Use the credit-risk background to motivate questions, not to claim that this
sample project implements a credit-risk model. Its generated entities and
Gold snapshot support discussion of customer, account, card, and transaction
history, but the project has no validated risk labels, policy rules, or
production risk measures. Ask what additional governed data, definitions,
controls, and validation a real risk use case would require. The semantic
model and report are designed but not yet created, so treat report-building
as a training activity or design exercise, not as an existing deliverable.

By the end, each group should be able to explain one path from source delivery
to an analytical result, justify at least one modelling or quality decision,
identify where SQL/dbt and Python/PySpark each contribute, and complete a
reviewable Git change. A successful outcome is understanding and repeatable
engineering habits, not merely a green pipeline run.

### The destination

> **[REFERENCE ONLY]**
```text
CSV deliveries in Files/landing/oyster/<UTC batch folder>
    -> Spark loader: latest selected batch, all business values as strings
    -> lh_oyster_path.dbo.ld_oys_*
    -> dbt running against dw_oyster_path
         -> Bronze current-state tables and history snapshots
         -> customer and card snapshots
         -> Silver dimensions and transaction fact
         -> Gold dimensions and daily account spend snapshot
```

In this exercise, “Bronze” means the Warehouse current-state and snapshot
history layer after landing. The address source is optional in dbt.
Other medallion implementations call the raw landed data Bronze. Agree on the
meaning rather than assuming the layer name defines storage semantics.



> **DAY 1 — CORE SESSION:** prepare the Fabric development workspace and create or confirm its capacity-backed `lh_oyster_path` Lakehouse. Stop when both are available; raw generation and data loading begin on Day 2.

## Before Part 0: Model and provision the platform

The source exercise begins with conceptual and physical modelling, then sets
up the Fabric workspace and Lakehouse before extraction or dbt. This section
adds those prerequisites using the entities and resource names implemented in
this repository. It guides the learner to create or verify those resources;
it does not claim that they already exist in the current workspace.

### The Oyster Bank business story

Oyster Bank serves individual customers and organizes them into customer
types, such as Regular and Premium. A customer has identifying and profile
information, including a name, date of birth, and tax identifier, and may have
one or more recorded addresses. The bank must be able to relate each address
back to its customer and distinguish address records, including by address
type.

Customers open bank accounts. Each account belongs to a customer and has an
account number, an account type such as Checking or Savings, a currency, and a
balance. One customer may hold multiple accounts. An account can in turn have
one or more debit cards. A card has a tier, such as Gold or Platinum, a
lifecycle status such as Active, Blocked, or Expired, and an expiry date. The
bank needs to connect each card to the account it belongs to.

Customers use their accounts for everyday transactions. Each transaction is
recorded as a ledger event with an identifier, the related account, an amount,
a timestamp, a counterparty, and a status such as Approved, Pending, or
Denied. An account can therefore be associated with many transaction events.
Keeping the event and its status makes it possible to analyze account activity
without treating a transaction as another version of the account itself.

The data platform follows this journey from generated source records to
analytics: retain each raw delivery, load the selected delivery into queryable
Landing tables, preserve observed customer, address, account, and card states,
and accumulate transaction events. Downstream models can then relate customer
and account history to transaction activity, examine customer spending, and
compare card tiers with customer or account activity. These are analytical
questions supported by the model, not claims about particular real customers
or actual bank operations.

The exercise solution does not include a separate prose brief for “The Oyster
Bank Story.” This narrative expands its stated customer journey, entity
relationships, and example attributes into a readable scenario; it is a
summary of the exercise, not a quotation. Some conceptual entities in that
model are not separate inputs in this repository; the implemented scope is
listed below.

### Iteration P1. Turn the business story into a data model

**Goal:** identify the five entities, their grains, and their stable keys.

**Reason and need:** joins and history cannot be correct until identity and
cardinality are explicit; table design follows this business contract.

**When and why used:** do this before writing files or tables; reuse the
contract when defining source tests, snapshots, and dimensional relationships.

Start from the customer journey: a customer opens an account, receives a debit
card, and makes transactions. Identify each entity, its stable key, and how
records relate before choosing table columns or types.

| Entity in this repository | Key and relationship |
|---|---|
| Customer | `CustomerID`; one customer can have multiple addresses and accounts |
| Customer address (`CustomerAdress` in the input file) | `AddressID`; `CustomerID` relates the address to its customer |
| Account | `AccountID`; `CustomerID` relates the account to its customer; one account can have multiple cards and transactions |
| Debit card | `CardID`; `AccountID` relates the card to its account |
| Transaction ledger | `TransactionID`; `AccountID` relates each event to its account |

These are the five entities generated by the current sample-data notebook.
The exercise's broader conceptual model also proposes reference entities such
as CustomerType, AccountType, Currency, CardTier, TransactionStatus, and
CounterParty. They are not separate inputs in this repository; for example,
`CardTier` is currently an attribute of DebitCard. Treat those additions as
future scope, not as tables already present in Landing.

The exercise's physical model suggests relational types such as integer keys,
decimal amounts, dates/timestamps, and variable-length text. Those are design
choices for typed downstream models, not the Landing contract: Landing keeps
business values as strings so identifiers and values such as postal codes
retain their original representation. Define and validate casts in Silver
rather than relying on CSV inference.

**Check:** trace every foreign key to its parent entity and confirm the key is
stable across deliveries. Decide how multiple customer addresses are
distinguished (the current input includes `AddressType`) before using them in
downstream joins.

### Iteration P2. Create or confirm the Fabric environment

**Goal:** finish Day 1 with an accessible development workspace and its Lakehouse.

**Reason and need:** correct code can still write to the wrong environment;
capacity, permissions, Git bindings, and resource names must be checked first.

**When and why used:** before running the generator or importing pipelines,
create or verify the destination that every later activity will reference.

Use a dedicated development workspace for the training. If an approved
workspace already exists, reuse it; otherwise create one, assign an available
Fabric capacity, and grant the participants the required workspace access.
The source exercise recommends separate Development, UAT, and Production
environments connected to source control; only the development workspace is
needed for this first-day gate. Additional environments are a later deployment
decision.

Connect the intended Fabric workspace to the correct Git provider, repository,
branch, and folder when workspace Git integration is part of the team's
workflow. Confirm the branch and sync state before making workspace changes.
Do not create a duplicate workspace just to match a label from the exercise
document. Create or reuse the Lakehouse below in the selected workspace.

| Exercise document label | Resource used in this repository |
|---|---|
| `lh_OysterLake` / `lh_Oysterlake` | `lh_oyster_path` |
| `nb_GenerateOysterData` | `nb_generate_deterministic_sample_data` |
| `pl_jb_landing_raw` | Proposed extraction pipeline name; verify the workspace asset before referencing it |

Create a Lakehouse named `lh_oyster_path` in the selected workspace if it does
not already exist. Do not create a duplicate when the approved Lakehouse is
already present.

**Day 1 acceptance:** the workspace is accessible, has an assigned capacity,
and contains the `lh_oyster_path` Lakehouse. Attach the Lakehouse as the
generator notebook's default before running it on Day 2; no data load is
required to complete Day 1.

### Iteration P3. Agree on the layer boundaries

**Goal:** assign file retention, current Landing state, and observed history
to distinct responsibilities.

**Reason and need:** an overwrite and a history-preserving load solve different
problems; confusing them can destroy replay or change-detection evidence.

**When and why used:** before implementing ingestion, use these boundaries to
decide which notebook or dbt resource owns each operation.

The intended path is:

> **[REFERENCE ONLY]**
```text
Synthetic source generation
    -> timestamped raw CSV delivery in Lakehouse Files
    -> selected delivery loaded into Landing Delta tables
    -> dbt reads Landing and stores history in the Warehouse Bronze layer
```

In the current implementation, generated files simulate extraction; they are
not read from a live banking system. The Landing loader selects a batch and
overwrites the current Landing tables, while dbt snapshots retain observed
entity history and the transaction ledger accumulates events. Keep the raw
deliveries for replay. These choices and their limits—including batch
completeness, deletes, CDC/CDF, and history between observations—are covered
in the extraction iterations below. Do not describe a full extract or snapshot
as capturing every source-side change.

## Part 0. Day 3 - Extraction

This section follows the source exercise's **Day 3 - Extraction** material;
in this six-day training plan, its generator and first Landing load are Day 2.
It does not teach generator development. Run the existing generator to obtain
a raw delivery, inspect the files, and then develop the Landing Delta loader.
It uses this repository's actual names rather than copying the document's
older examples literally.

The `E` iteration prefix keeps the existing dbt iteration numbers stable.
The generator is a prerequisite only: use it as supplied. These are
documentation and implementation instructions, not a claim that a pipeline
has been deployed or run.

### Iteration E1. Agree on the extraction boundary

**Goal:** separate raw delivery, Landing Delta, and Bronze history.

**Reason and need:** file generation is not a database connector or a history
load; each stage needs its own input, output, and acceptance condition.

**When and why used:** before creating extraction assets, use this contract
to choose activities and prevent a pipeline from bypassing validation.

Before creating anything, distinguish these three responsibilities:

> **[REFERENCE ONLY]**
```text
Landing Raw:   retain delivered files under Files/
Landing Delta: expose the selected delivery as queryable Delta tables
Bronze:        retain observed history using dbt snapshots / event accumulation
```

In the exercise, a notebook **simulates** source extraction by generating files.
It is not a connector reading a real operational banking database.

| Document example | Name used in this repository |
|---|---|
| lh_OysterLake / lh_Oysterlake | lh_oyster_path |
| nb_GenerateOysterData | nb_generate_deterministic_sample_data |
| Files/landing/Oyster | Files/landing/oyster |
| num_customers | CUSTOMER_COUNT |
| pl_jb_landing_raw | Proposed pipeline name from the document |

**Why:** names and path casing must agree before the first read or write.
Do not create a second Lakehouse or generator just to match an older label.

**Check:** identify the intended workspace, attached capacity, and existing
`lh_oyster_path` Lakehouse. Confirm the operator has the required access.

### Iteration E2. Run the existing generator (do not develop it)

> **Current code:** the generator uses 102 customers and writes under
> `Files/landing/oyster`; its pipeline's `num_customers` value does not control
> that constant. See [Generate raw data](#1-generate-raw-data) before running.

**Goal:** produce one known-good raw delivery for the Landing exercise.

**Reason and need:** the Landing loader needs real files to read, but developing
the generator is outside this tutorial. The generator is an existing, tested
input component.

**When and why used:** run it once before developing or testing the Landing
loader. Run it again only when a fresh delivery is intentionally required.

1. Open the existing `nb_generate_deterministic_sample_data` notebook in the
   intended Fabric workspace.
2. Verify that its default Lakehouse is `lh_oyster_path`.
3. Run the notebook using its existing defaults.
4. Open the Lakehouse **Files** browser and inspect the new timestamped
   delivery under the current implementation's `Files/oyster/landing_raw`
   location.
5. Confirm that the expected CSV files are present before proceeding.

Do not recreate the generator, change its data-generation logic, or add its
internal code to this tutorial. Its implementation is deliberately out of
scope. The checked-in generator also creates a nested JSON representation of
`Transaction_Ledger`; the CSV Landing pipeline is the default path described
in the current implementation guide.

**Acceptance:** one complete raw delivery exists in the Lakehouse and is
available to the Landing notebook. A successful generator run alone is not
proof that Landing Delta tables exist.

### Iteration E11. Introduce the simplest Landing Delta load

> **Current code:** the checked-in
> [CSV loader](../../fabric-artifacts/notebooks/nb_csv_load_source_to_ld.Notebook/notebook-content.py)
> rebuilds one entity from all eligible batches and keeps the latest row per
> key, rather than loading only one file. See [the current contract](#csv-implementation-contract).
> Follow [D2.1-D2.8](#code-day-2-read-a-file-write-delta-then-parameterize)
> for the complete incremental route, including parameters and CustomerAddress.

**Goal:** read one verified Customer CSV and write one Landing table.

**Reason and need:** first prove the file-to-table mechanism before introducing
discovery, loops, metadata, and validation.

**When and why used:** after raw delivery acceptance, use this learning probe
to distinguish Files from Tables; later iterations replace its minimal reader.

Open the separate training notebook from D2.1 and attach the same default
Lakehouse. Do not edit the existing loader down to an incomplete example.

For an optional manual exercise, first read one known file. Replace the
angle-bracket path with the verified Customer file from the completed delivery.
Do not introduce discovery, parameters or a write in this first cell:

> **[OPTIONAL EXTENSION]**
```python
source_path = "Files/oyster/landing_raw/<batch>/Customer_<batch>_core.csv"
df = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .load(source_path)
)
display(df.limit(10))
df.printSchema()
source_count = df.count()
if source_count == 0:
    raise ValueError(f"No data rows in {source_path}")
```

Only after the rows/schema are correct, add a second cell to persist the
DataFrame to a training-only Delta target:

> **[OPTIONAL EXTENSION]**
```python
target_table = "tutorial_ld_oys_customer"
df.write.format("delta").mode("overwrite").saveAsTable(target_table)
```

Then add a third cell to read back the persisted table:

> **[OPTIONAL EXTENSION]**
```python
loaded = spark.table(target_table)
if loaded.count() != source_count:
    raise ValueError(f"Source/target count mismatch for {target_table}")
display(loaded.limit(10))
```

These cells deliberately supply their own path; notebook Python variables are
not shared across pipeline activities. Next introduce the source/root/target
parameters exactly as shown in [D2.4](#d24-introduce-inputs-only-after-the-literal-readwrite-works).

**Why:** first understand one read and one write. Do not replace the final
validated loader with this stripped-down example.

This example uses one explicitly verified file, not an automatically selected
newest folder. It deliberately does not implement the production loader's date
cutoff, strict validation, metadata, or replay behavior.

**Check:** inspect `tutorial_ld_oys_customer` from the attached Lakehouse and confirm
its count matches the CSV. The input files remain under **Files**; the Delta
table is a different object under **Tables**.

**What this one-table probe demonstrates**

This probe demonstrates the read, persist, and verify steps for one entity.
It does not meet the Day 2 gate: Customer, CustomerAddress, Account, DebitCard,
and Transaction_Ledger must all be present as canonical Delta tables. The
current pipeline handles only the four generated entities until extended.
The three cells above intentionally separate:

1. **Read:** load one known CSV into a Spark DataFrame and inspect its rows and
   schema.
2. **Persist:** write that DataFrame to `tutorial_ld_oys_customer` as Delta.
3. **Verify:** read the table back and compare its row count and sample values
   with the source file.

These cells form the complete one-table probe. Continue through D2.4-D2.8 for
the parameterized five-entity acceptance; use D6.5 for pipeline construction.
The following background sections explain older loader/pipeline design choices.

For the current checked-in loader, the notebook parameter is
`p_in_table_name`; the destination is derived as
`dbo.ld_oys_<lowercase source name>`. The current implementation guide at the
start of this document is authoritative for the actual loader's batch-date
semantics and validation behavior. Older snippets below are retained as
historical teaching iterations and must not be copied over the current
notebook without checking the current source.

#### Iterative extensions after the minimum Delta table

The following are historical teaching fragments, not a second executable
route. Use D2.1-D2.8 for the current teaching order and current `m_*` metadata.
These older examples use different roots, naming and single-batch semantics.
The small snippets below illustrate the progression; they are not a replacement
for the checked-in notebook, whose current batch contract is `p_load_date`
(inclusive date cutoff) and whose source selector is `p_in_table_name`.

**C4. Parameterize the source table name**

**Goal:** make the entity being loaded an input rather than a hardcoded value.

**Reason and need:** the same notebook should load Customer, Account, DebitCard
and Transaction_Ledger without maintaining a separate notebook per entity.

**When and why used:** introduce this after the first table works; it is needed
when the loader is reused manually or invoked from a pipeline ForEach.

> **[OPTIONAL EXTENSION]**
```python
p_in_table_name = "Customer"
```

Mark the cell as a Fabric parameter cell when using it as a notebook base
parameter. The current checked-in notebook already uses the name
`p_in_table_name`.

**C5. Derive the output table name**

**Goal:** derive the Delta destination from the selected source entity.

**Reason and need:** destination names should follow one convention and should
not need a separate hardcoded assignment for every source.

**When and why used:** immediately after introducing `p_in_table_name`, before
adding multiple entities to the pipeline.

> **[OPTIONAL EXTENSION]**
```python
target_table = f"dbo.ld_oys_{p_in_table_name.lower()}"
```

For example, `Customer` becomes `dbo.ld_oys_customer`, and
`CustomerAdress` becomes `dbo.ld_oys_customeradress`. Preserve the source's
spelling; do not silently rename it to `customeraddress`.

**C6. Check the root and selected batch folder**

**Goal:** fail with a useful message when the expected Lakehouse folder is not
available.

**Reason and need:** a missing folder should not become an opaque Spark read
error or be mistaken for an empty source.

**When and why used:** add this before constructing the CSV read path. This
example is for the historical one-batch learning probe; the current loader
uses its documented date-cutoff selection instead.

> **[OPTIONAL EXTENSION]**
```python
import re

p_root_path = "Files/landing/oyster"
batch_folders = [
    f.name.rstrip("/")
    for f in notebookutils.fs.ls(p_root_path)
    if f.isDir and re.fullmatch(r"\d{14}", f.name.rstrip("/"))
]
if not batch_folders:
    raise FileNotFoundError(f"No batch folders found under {p_root_path}")

batch_folder = max(batch_folders)
batch_path = f"{p_root_path}/{batch_folder}"
```

The `notebookutils.fs.ls` call also verifies that the root can be listed. An
explicit batch should be checked against `batch_folders` rather than silently
falling back to the latest batch.

**C7. Check that the source file exists**

**Goal:** verify that the selected entity has at least one matching CSV before
calling Spark's CSV reader.

**Reason and need:** a folder can exist while the requested entity file is
missing; checking the entity separately makes the failure actionable.

**When and why used:** after selecting the batch and before `spark.read`.
This guard is a recommended teaching addition; the source documentation does
not show a separate file-existence guard in the current loader.

> **[OPTIONAL EXTENSION]**
```python
entries = notebookutils.fs.ls(batch_path)
source_files = [
    f for f in entries
    if not f.isDir
    and f.name.startswith(f"{p_in_table_name}_")
    and f.name.lower().endswith(".csv")
]
if not source_files:
    raise FileNotFoundError(
        f"No CSV file for {p_in_table_name} found in {batch_path}"
    )
```

**C8. Read only after the checks pass**

**Goal:** keep the read step separate from path resolution and validation.

**Reason and need:** when a read fails, the selected root, batch, and file can
be inspected independently.

**When and why used:** after C6 and C7 pass; use the same string-preserving
reader setting for every entity.

> **[OPTIONAL EXTENSION]**
```python
source_path = f"{batch_path}/{source_files[0].name}"
df = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .load(source_path)
)
display(df.limit(10))
```

If the design intentionally allows multiple files for one entity in the same
batch, read all validated matches rather than selecting `[0]`; the current
implementation reads matching CSV files through the configured date cutoff.

**C9. Write and verify the parameterized target**

**Goal:** persist the DataFrame to the destination derived in C5 and read it
back.

**Reason and need:** this proves the parameter controls both the source and
the target, not merely the notebook's display output.

**When and why used:** after the input checks and DataFrame inspection pass.

> **[OPTIONAL EXTENSION]**
```python
df.write.format("delta").mode("overwrite").saveAsTable(target_table)
loaded = spark.table(target_table)
print(f"Loaded {loaded.count()} rows into {target_table}")
display(loaded.limit(10))
```

**C10 onward.** Add required-header validation, business-key validation,
lineage columns, multi-entity preparation, and pipeline routing using the
subsequent historical iterations 13-18 and L1-L2. These are framework
capabilities, not prerequisites for beginning dbt once the required Landing
Delta table is present and verified.

The document initially reads across all timestamped folders. We intentionally
avoid that for repeated full extracts: it would combine historical copies and
duplicate keys. The next iteration adds explicit latest-batch selection;
iterations 13-18 in the Day 3 loader improvements below generalize and validate
all five entities.

### Iteration E11a. Select one batch folder

**Goal:** remove dependence on generator variables by selecting one delivery.

**Reason and need:** separate notebook activities do not share Python state;
reading every full extract would duplicate business keys.

**When and why used:** once the single-file read works, use explicit selection
for standalone loads and later pass a pinned batch from the Landing pipeline.

Replace the manually supplied delivery path with explicit folder discovery
inside the loader notebook:

> **[OPTIONAL EXTENSION]**
```python
import re

p_root_path = "Files/landing/oyster"
batch_folders = [
    f.name.rstrip("/")
    for f in notebookutils.fs.ls(p_root_path)
    if f.isDir and re.fullmatch(r"\d{14}", f.name.rstrip("/"))
]
if not batch_folders:
    raise FileNotFoundError(f"No batch folders found under {p_root_path}")
batch_folder = max(batch_folders)
source_path = f"{p_root_path}/{batch_folder}/Customer_*.csv"
```

Use this `source_path` in the reader from E11. The loader no longer depends on
Python variables from the generator notebook.

**Why:** folders use sortable UTC `yyyyMMddHHmmss` names. Combining all full
extracts would repeat keys and break snapshot assumptions.

**Decision:** latest-folder ingestion is appropriate for complete current-state
extracts. It is not a general solution for event batches: skipping a folder can
lose events. A snapshot cannot recover data it never read.

Do not depend on `/**/` as arbitrary-depth recursion in Spark file globs.
`recursiveFileLookup` is an alternative for intentionally reading all matching
files, not for selecting only the newest delivery.

**Check:** log the selected folder and verify that no older files were read.
A greatest folder name does not prove a producer has finished writing it.

### Iteration 9. Keep landing business values as strings

**Goal:** preserve source representations consistently in every Landing entity.

**Reason and need:** inference can strip leading zeros or change types across
batches; raw ingestion should not silently redefine the business contract.

**When and why used:** while generalizing the reader, retain text for audit
and defer deliberate conversions and conversion tests to Silver staging.

Apply the same reader setting to all five entities:

> **[OPTIONAL EXTENSION]**
```python
df = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .load(path)
)
```

**Why:** inference can change types between batches, strip meaningful leading
zeros, and make raw ingestion dependent on sample contents.

**Decision:** explicit typed schemas are another valid approach when the source
contract is strong. We chose raw text and deferred casts and value-quality rules
to Silver. This does not mean all malformed CSV records are now validated.

**Fabric prerequisite:** attach `lh_oyster_path` as the default Lakehouse before
running either notebook. A frozen `%%configure` cell and empty dependency
metadata do not establish that the Lakehouse is attached.

### Iteration E12. Choose load and history semantics before expanding

**Goal:** decide overwrite, retention, and history behavior explicitly.

**Reason and need:** full-state extracts and event batches have different
delete and replay semantics; the wrong choice can lose events or invent deletes.

**When and why used:** before the all-entity loader, use these choices to
justify Landing overwrite, four snapshots, and a separate incremental ledger.

| Decision | Choice here | Choose differently when |
|---|---|---|
| Full overwrite vs merge | Overwrite current-state Landing Delta | Deliveries are changes-only, or volume requires incremental processing |
| Raw preservation | Retain timestamped input folders | A governed alternative archive provides equivalent replay/audit |
| History location | Four Bronze snapshots; append-only ledger | Different history consumers or source semantics justify another design |
| CDF | Not explicitly enabled by this implementation | A supported downstream consumer and checkpoint/retention design need it |
| Next orchestration step | Loader after a successful complete delivery | Independent event sources require separate batch coordination |

**ODS:** the entity landing tables are a lightweight current-state view, not a
history archive. For the ledger, “current landing” means the selected event
delivery; it is not guaranteed to contain every event accumulated in Bronze.

**CDC vs CDF:** CDC captures source-side changes. Delta CDF exposes changes made
to a Delta table. Enabling CDF does not automatically make this dbt Warehouse
implementation consume it, nor does a full overwrite necessarily describe
minimal business changes. A real CDC design must represent deletes explicitly;
an update timestamp alone generally cannot reveal deleted source rows.

**History limitation:** snapshots retain versions they observe, not every
intermediate source change. Retained raw batches can support replay, but must
be processed in order; merely overwriting landing repeatedly can hide unobserved
states.

**Completion boundary:** before selecting the greatest timestamp folder in an
automated load, establish that the producer has finished all files. A manifest
or equivalent handoff is a future improvement, not implemented protection.
If adding the loader as another pipeline activity, use a success dependency and
an explicit delivery handoff rather than assuming “latest” identifies this run.



> **DAY 2 — CORE SESSION:** generate one raw delivery, provide the CustomerAddress source, run the configured Landing pipeline, and verify all five required entities as Delta tables. The current generator and loader need the address support documented in the Day 2 plan; the manual one-table E11 snippet is only a learning probe.

### Improve the loader, one responsibility at a time

> Historical design: iterations 13-22 below describe the earlier multi-entity
> loader. The current notebook loads one source per invocation, accepts
> `p_in_table_name`, derives the target as `dbo.ld_oys_<lowercase source name>`,
> and does not validate business keys or required columns. Historical examples
> may refer to the former `ld_oys_customeraddress` name; the current target is
> `ld_oys_customeradress`. See the config-driven pipeline section for its current contract.

The current CSV loader retains all input columns as strings and adds its three
lineage columns using `withColumn` before writing the Delta table:

> **[OPTIONAL EXTENSION]**
```python
out = (
    df.withColumn("meta_batch_timestamp", F.lit(batch_ts))
    .withColumn("meta_load_timestamp", F.lit(load_ts))
    .withColumn("meta_source_file", F.col("_metadata.file_name"))
)
```

`meta_batch_timestamp` comes from the UTC batch-folder name;
`meta_load_timestamp` is the UTC load time for this notebook invocation; and
`meta_source_file` identifies the input file. Per-entity invocations share the
batch timestamp, not necessarily the load timestamp. The loader rejects empty
inputs and case-insensitive collisions with these metadata column names before
overwriting the target. It then verifies only that target's rows and timestamps.
It does not add the `m_*` metadata columns.

These are shared changes for every entity. They replace the duplicated
single-Customer example and frozen multi-table loop with one execution path.
Their existing iteration numbers are retained even though this section now
appears before dbt setup.

### Iteration 13. Centralize the entity configuration

> **Current code:** required columns and keys are in the CSV notebook's
> `core_tables`; pipeline routing is controlled separately by the Lakehouse
> `load_config.csv`. That runtime CSV is not checked in.

**Goal:** put each entity's destination, key, and required columns in one mapping.

**Reason and need:** duplicated read/write loops drift; configuration lets one
validated mechanism serve every entity without copying its logic.

**When and why used:** after proving Customer ingestion, use the mapping to
expand to five entities and support pipeline-selected subsets later.

> **[OPTIONAL EXTENSION]**
```python
ENTITIES = {
    "Customer": ("dbo.ld_oys_customer", "CustomerID",
                 ["CustomerID", "FirstName", "LastName"]),
    "CustomerAdress": ("dbo.ld_oys_customeraddress", "AddressID",
                       ["AddressID", "CustomerID", "AddressType", "Country",
                        "PostalCode", "City", "Street", "HouseNumber"]),
    "Account": ("dbo.ld_oys_account", "AccountID",
                ["AccountID", "CustomerID", "Balance"]),
    "DebitCard": ("dbo.ld_oys_debitcard", "CardID",
                  ["CardID", "AccountID", "CardTier", "IsActive"]),
    "Transaction_Ledger": ("dbo.ld_oys_transaction_ledger", "TransactionID",
                           ["TransactionID", "AccountID", "Amount", "Timestamp"]),
}
```

**Why:** table names, required columns, and keys have one shared mechanism.
The generator writes both transaction CSV and JSON; this loader uses CSV
(the JSON alternative is described at the end of Part 0).

### Iteration 14. Add pipeline parameters

**Goal:** expose batch, entity selection, root path, and debugging as inputs.

**Reason and need:** replay and diagnosis should not require logic edits;
invalid explicit input must fail rather than fall back to a different delivery.

**When and why used:** before pipeline integration, mark and verify the
parameter cell so both manual tests and activity overrides use the same path.

Put these defaults in a dedicated cell:

> **[OPTIONAL EXTENSION]**
```python
p_root_path = "Files/landing/oyster"
p_batch_folder = ""
p_entities = ""
p_debug = 0
```

Mark it **Toggle parameter cell** in Fabric and save/sync the resulting metadata.
The current exported notebook already has the `# PARAMETERS CELL` marker and
uses `p_in_table_name` instead of this historical `p_entities` parameter.

Selection logic:

> **[OPTIONAL EXTENSION]**
```python
selected = [e.strip() for e in p_entities.split(",") if e.strip()] or list(ENTITIES)
unknown = sorted(set(selected) - set(ENTITIES))
if unknown:
    raise ValueError(f"Unknown entities: {unknown}. Allowed: {list(ENTITIES)}")

if p_batch_folder and p_batch_folder not in batch_folders:
    raise FileNotFoundError(f"Batch folder {p_batch_folder} not found under {p_root_path}")
batch_folder = p_batch_folder or max(batch_folders)
```

**Why:** replay an explicit batch or diagnose one entity without editing logic.
Partial entity loads can leave tables on different batches: do not run snapshots
until cross-table consistency is restored.

### Iteration 15. Validate required headers and keep extra columns

**Goal:** reject missing required fields while retaining unexpected fields.

**Reason and need:** downstream models depend on known names; silently
dropping new fields loses evidence of source-contract changes.

**When and why used:** inside preparation, check headers before writes and
use warnings to trigger review of later dbt source and staging changes.

Inside the shared `prepare(file_prefix)` function:

> **[OPTIONAL EXTENSION]**
```python
missing = [c for c in required_columns if c not in df.columns]
if missing:
    raise ValueError(f"{file_prefix}: missing columns {missing}. Header was {df.columns}")
extra = [c for c in df.columns if c not in required_columns]
if extra:
    print(f"WARNING {file_prefix}: unexpected columns {extra} are kept (landing schema grows)")
```

**Decision:** we chose to preserve unexpected columns, not drop them. Required
columns come first, extras follow. Schema changes still need review downstream.

**Limit:** this is a required-name check, not a full CSV header/record validator.
Spark may rename duplicate headers; do not rely on that as complete duplicate
validation, especially for unexpected columns or multiple input files.

### Iteration 16. Reject empty business keys

**Goal:** prevent NULL or blank entity identifiers from entering Landing.

**Reason and need:** snapshots and event identity require usable keys;
invalid identifiers must not become ambiguous history or deduplication inputs.

**When and why used:** during preparation and before overwrite, protect this
ingestion path; later dbt tests independently validate persisted keys.

> **[OPTIONAL EXTENSION]**
```python
from pyspark.sql import functions as F

empty_keys = df.filter(
    F.col(business_key).isNull() | (F.trim(F.col(business_key)) == "")
).count()
if empty_keys:
    raise ValueError(f"{file_prefix}: {empty_keys} row(s) with empty {business_key} in {path}")
```

**Why:** snapshots and event deduplication require usable keys. This rejects blank
keys but does not normalize valid keys or reject duplicates.

### Iteration 17. Add batch time, shared load time, and source filename

**Goal:** attach observation, execution, and file lineage to each loaded row.

**Reason and need:** business timestamps do not identify a delivery, and load
time alone cannot distinguish an old extract reloaded today.

**When and why used:** during projection, create the metadata later consumed
by source freshness, snapshot timing, reconciliation, and run investigation.

Resolve these once per notebook execution:

> **[OPTIONAL EXTENSION]**
```python
from datetime import datetime, timezone

batch_ts = datetime.strptime(batch_folder, "%Y%m%d%H%M%S")
load_ts = datetime.now(timezone.utc).replace(tzinfo=None)
```

Project the metadata from the file-source DataFrame:

> **[OPTIONAL EXTENSION]**
```python
out = df.select(
    *required_columns,
    *extra,
    F.lit(batch_ts).alias("meta_batch_timestamp"),
    F.lit(load_ts).alias("meta_load_timestamp"),
    F.col("_metadata.file_name").alias("meta_source_file"),
)
```

When documenting dbt sources later, include `meta_batch_timestamp` with
`data_type: datetime2(6)` for all five tables.

| Field | Meaning |
|---|---|
| meta_batch_timestamp | UTC source extract observation time encoded in the folder |
| meta_load_timestamp | Shared UTC loader execution time |
| meta_source_file | Input filename |

**Important:** extract time is not necessarily business-effective change time.
Verify Spark session timezone handling is UTC; a naive Python datetime alone
does not establish the session timezone.

**Why `_metadata.file_name`:** select file metadata directly from the file reader
rather than deriving a filename from `input_file_name()`. Verify support in the
chosen Fabric runtime. Source fields named `_metadata` or our `meta_*` fields
would need an explicit collision policy.

### Iteration 18. Validate every selected entity before writing any table

**Goal:** separate preparation from the write loop for the selected entities.

**Reason and need:** known input defects should fail before overwrites start;
this reduces partial loads without claiming a cross-table transaction.

**When and why used:** once shared checks exist, apply them before a standalone
all-entity load; account for weaker per-entity protection in the later ForEach.

> **[OPTIONAL EXTENSION]**
```python
prepared = {e: prepare(e) for e in selected}

for file_prefix, (table_name, out) in prepared.items():
    (
        out.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )
    print(f"Loaded {file_prefix} -> {table_name}")
    if int(p_debug):
        display(spark.table(table_name).limit(10))
```

**Why:** detect the implemented input checks before starting overwrites.
Do not say this makes the batch atomic: Spark is lazy, data can be reread, and a
write can fail after earlier writes succeeded. Delta protects each individual
table commit, not all five as one transaction.

**Check:** inspect counts and metadata for all tables. Multiple files can produce
multiple groups per table; the important shared value is the selected batch.

### Iteration 26. Reject empty entity deliveries before deletion detection

**Goal:** stop header-only files from replacing a populated entity table.

**Reason and need:** downstream full-state snapshots could interpret an empty
broken delivery as every entity having disappeared.

**When and why used:** add this guard before enabling snapshot deletes and
before accepting the complete loader for pipeline execution.

In the loader, immediately after reading `df`:

> **[OPTIONAL EXTENSION]**
```python
if not df.take(1):
    raise ValueError(f"{file_prefix}: source file contains no data rows in {path}")
```

**Why:** a header-only delivery must not silently become mass deletion when
downstream snapshots compare complete extracts.

**Trade-off:** zero rows could be legitimate. For this exercise we fail closed.
A production completion manifest should distinguish a successful empty extract
from a broken one. This guard cannot detect a non-empty but incomplete extract.

### Complete loader: assemble the cells before moving on to dbt

**Goal:** assemble and manually accept the loader's single execution path.

**Reason and need:** isolated improvements must work together; cell order,
parameters, validation, writes, and read-back checks form one usable notebook.

**When and why used:** after all loader iterations, verify all five entities
before creating the Landing child pipeline in L1-L2 below.

All loader changes are now together. Historical iteration labels are retained;
follow their order here rather than their numeric values.
The following cells assemble the current loader's behaviour without the Git
export metadata. Keep the default Lakehouse attachment from E3. If using
`%%configure`, it belongs before these cells, as shown in E3.

**Cell 1 - parameters:** mark this cell as the Fabric parameter cell.

**Goal:** expose invocation defaults in one recognized parameter cell.

**Reason and need:** pipeline overrides must not be overwritten by later
assignments or ignored because the cell has not been marked correctly.

**When and why used:** assemble this cell first; manual runs use its defaults
and the Landing activity later supplies the same exact input names.

> **[OPTIONAL EXTENSION]**
```python
p_root_path = "Files/landing/oyster"
p_batch_folder = ""
p_entities = ""
p_debug = 0
```

**Cell 2 - configuration and batch selection:**

**Goal:** validate entity selection and resolve one shared batch and load time.

**Reason and need:** every prepared entity must use the same delivery identity;
invalid inputs should fail before any table is touched.

**When and why used:** after parameter initialization, run this cell before
preparing DataFrames so the write loop has explicit, consistent inputs.

> **[OPTIONAL EXTENSION]**
```python
import re
from datetime import datetime, timezone
from pyspark.sql import functions as F

ENTITIES = {
    "Customer": ("dbo.ld_oys_customer", "CustomerID",
                 ["CustomerID", "FirstName", "LastName"]),
    "CustomerAdress": ("dbo.ld_oys_customeraddress", "AddressID",
                       ["AddressID", "CustomerID", "AddressType", "Country",
                        "PostalCode", "City", "Street", "HouseNumber"]),
    "Account": ("dbo.ld_oys_account", "AccountID",
                ["AccountID", "CustomerID", "Balance"]),
    "DebitCard": ("dbo.ld_oys_debitcard", "CardID",
                  ["CardID", "AccountID", "CardTier", "IsActive"]),
    "Transaction_Ledger": ("dbo.ld_oys_transaction_ledger", "TransactionID",
                           ["TransactionID", "AccountID", "Amount", "Timestamp"]),
}

selected = [e.strip() for e in p_entities.split(",") if e.strip()] or list(ENTITIES)
unknown = sorted(set(selected) - set(ENTITIES))
if unknown:
    raise ValueError(f"Unknown entities: {unknown}. Allowed: {list(ENTITIES)}")

batch_folders = [
    f.name.rstrip("/")
    for f in notebookutils.fs.ls(p_root_path)
    if f.isDir and re.fullmatch(r"\d{14}", f.name.rstrip("/"))
]
if not batch_folders:
    raise FileNotFoundError(f"No batch folders found under {p_root_path}")
if p_batch_folder and p_batch_folder not in batch_folders:
    raise FileNotFoundError(f"Batch folder {p_batch_folder} not found under {p_root_path}")
batch_folder = p_batch_folder or max(batch_folders)

batch_ts = datetime.strptime(batch_folder, "%Y%m%d%H%M%S")
load_ts = datetime.now(timezone.utc).replace(tzinfo=None)
print(f"Batch {batch_folder} (of {len(batch_folders)}) | entities: {selected} | load_ts (UTC): {load_ts}")
```

**Cell 3 - prepare every entity, then write:**

**Goal:** combine the reader, guards, metadata projection, and overwrite loop.

**Reason and need:** the earlier isolated changes must protect the actual
execution path; preparation should expose known input defects before writes.

**When and why used:** after configuration succeeds, prepare the selected
entities, then write them; a failed write still requires partial-load recovery.

> **[OPTIONAL EXTENSION]**
```python
def prepare(file_prefix):
    table_name, business_key, required_columns = ENTITIES[file_prefix]
    path = f"{p_root_path}/{batch_folder}/{file_prefix}_*.csv"

    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .load(path)
    )

    if not df.take(1):
        raise ValueError(f"{file_prefix}: source file contains no data rows in {path}")

    missing = [c for c in required_columns if c not in df.columns]
    if missing:
        raise ValueError(f"{file_prefix}: missing columns {missing}. Header was {df.columns}")
    extra = [c for c in df.columns if c not in required_columns]
    if extra:
        print(f"WARNING {file_prefix}: unexpected columns {extra} are kept (landing schema grows)")

    empty_keys = df.filter(
        F.col(business_key).isNull() | (F.trim(F.col(business_key)) == "")
    ).count()
    if empty_keys:
        raise ValueError(f"{file_prefix}: {empty_keys} row(s) with empty {business_key} in {path}")

    out = df.select(
        *required_columns,
        *extra,
        F.lit(batch_ts).alias("meta_batch_timestamp"),
        F.lit(load_ts).alias("meta_load_timestamp"),
        F.col("_metadata.file_name").alias("meta_source_file"),
    )
    return table_name, out


prepared = {e: prepare(e) for e in selected}

for file_prefix, (table_name, out) in prepared.items():
    (
        out.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )
    print(f"Loaded {file_prefix} -> {table_name}")
    if int(p_debug):
        display(spark.table(table_name).limit(10))
```

**Cell 4 - verify the tables written by this historical invocation:** read back
only the targets in `prepared`, which is built from `p_entities`. The current
[CSV loader](../../fabric-artifacts/040_Notebooks/030_Framework_notebooks/020_Landing_delta/nb_csv_load_source_to_ld.Notebook/notebook-content.py)
instead reads back its single derived target. Both report row counts by source
file and fail if a checked table is empty or contains an unexpected batch or
load timestamp. A pipeline iteration does not check tables owned by other
iterations, which may not exist yet or may still contain a previous batch.

**Goal:** confirm the persisted output of this invocation, not unrelated tables.

**Reason and need:** a successful write submission is insufficient evidence
of row counts and correct metadata, especially for per-entity pipeline calls.

**When and why used:** immediately after the write loop, read back its selected
targets; reserve cross-table acceptance for completion of the whole Landing child.

**Optional full-batch check (separate from the loader):** run this Spark SQL
cell after a standalone all-entity load or after the ForEach has succeeded
with all five canonical landing targets enabled:

> **[OPTIONAL EXTENSION]**
```sql
%%sql
SELECT 'customer' AS tbl, meta_batch_timestamp, meta_load_timestamp, meta_source_file, COUNT(*) AS row_count
FROM dbo.ld_oys_customer GROUP BY meta_batch_timestamp, meta_load_timestamp, meta_source_file
UNION ALL
SELECT 'customer_address', meta_batch_timestamp, meta_load_timestamp, meta_source_file, COUNT(*)
FROM dbo.ld_oys_customeraddress GROUP BY meta_batch_timestamp, meta_load_timestamp, meta_source_file
UNION ALL
SELECT 'account', meta_batch_timestamp, meta_load_timestamp, meta_source_file, COUNT(*)
FROM dbo.ld_oys_account GROUP BY meta_batch_timestamp, meta_load_timestamp, meta_source_file
UNION ALL
SELECT 'debitcard', meta_batch_timestamp, meta_load_timestamp, meta_source_file, COUNT(*)
FROM dbo.ld_oys_debitcard GROUP BY meta_batch_timestamp, meta_load_timestamp, meta_source_file
UNION ALL
SELECT 'transaction_ledger', meta_batch_timestamp, meta_load_timestamp, meta_source_file, COUNT(*)
FROM dbo.ld_oys_transaction_ledger GROUP BY meta_batch_timestamp, meta_load_timestamp, meta_source_file;
```

**Acceptance:** all five tables show the expected `meta_batch_timestamp`.
`meta_load_timestamp` is shared only within one notebook invocation; separate
ForEach iterations can have different load times. Business values remain
strings, and all required columns exist. These checks do not add cross-table
atomicity, uniqueness enforcement, or a producer-completion protocol; the
limits discussed above still apply.

### Alternative: the source delivers JSON instead of CSV

> **Current code:** the Landing pipeline has a JSON switch branch. The
> [JSON loader](../../fabric-artifacts/040_Notebooks/030_Framework_notebooks/020_Landing_delta/nb_json_load_source_to_ld.Notebook/notebook-content.py)
> currently expects a `_core.json` suffix that the checked-in generator does
> not produce; select only one transaction format per run.

**Goal:** show how the same Landing table is produced when a source sends
nested JSON instead of a flat CSV file. The example is the transaction ledger,
which the generator also writes as `Transaction_Ledger_<run timestamp>.json`.
The notebook is `nb_json_load_source_to_ld`, placed next to the CSV loader.
It accepts the same root, batch and source-name parameters as the CSV loader
and derives the same target name. Its nested schema currently supports only
`Transaction_Ledger`; other JSON sources fail before loading.

**Why it matters:** many sources (APIs, event exports) deliver documents, not
rows. Landing must still expose one row per business record with the same
column contract, so that dbt sources, snapshots and tests stay unchanged.

**The input shape:** JSON Lines, one document per account. Transactions are
grouped into arrays of 20, so the payload is an array of arrays:

> **[OPTIONAL EXTENSION]**
```json
{"SourceSystem": "oyster", "IngestDate": "20261118072024",
 "Data": {"AccountID": 1001,
          "TransactionBatches": [
            [{"TransactionID": 1, "AccountID": 1001, "Amount": "12.30", "Timestamp": "2026-10-02 14:05:11"}, "... up to 20"],
            [{"TransactionID": 21, "AccountID": 1001, "Amount": "4.10", "Timestamp": "2026-10-09 08:41:52"}]
          ]}}
```

#### Step 1. Read with an explicit schema

**Goal:** read nested JSON into a predictable, string-valued document structure.

**Reason and need:** inference and permissive parsing can change the Landing
contract or conceal malformed input.

**When and why used:** only for the optional JSON route, establish the reader
before validating nesting or converting documents to transaction rows.

> **[OPTIONAL EXTENSION]**
```python
transaction_schema = StructType([StructField(c, StringType()) for c in REQUIRED_COLUMNS])
document_schema = StructType([
    StructField("SourceSystem", StringType()),
    StructField("IngestDate", StringType()),
    StructField("Data", StructType([
        StructField("AccountID", StringType()),
        StructField("TransactionBatches", ArrayType(ArrayType(transaction_schema))),
    ])),
])

documents = (
    spark.read.schema(document_schema)
    .option("mode", "FAILFAST")        # a malformed JSON line fails the run instead of becoming a null row
    .json(f"{p_root_path}/{batch_folder}/Transaction_Ledger_*.json")
    .select("*", F.col("_metadata.file_name").alias("meta_source_file"))
)
```

**Why:** schema inference costs an extra pass and can change types between
deliveries. Every leaf is `STRING`, exactly like the CSV Landing. The generator
writes IDs as JSON integers and the amount and timestamp as strings, matching
the CSV values; arbitrary JSON number representations are not guaranteed to
preserve their original spelling. Typing stays in Silver. `FAILFAST` turns a broken line
into a failed run; the default `PERMISSIVE` mode would load it as a null row.

#### Step 2. Validate the envelope before exploding

**Goal:** reject missing parents and NULL or empty transaction batches.

**Reason and need:** flattening and exploding can remove damaged documents
without an error; row-level checks cannot recover those discarded parents.

**When and why used:** after JSON reading but before flattening, ensure each
document can legitimately contribute transaction rows.

> **[OPTIONAL EXTENSION]**
```python
bad_envelopes = documents.filter(
    F.col("Data.AccountID").isNull()
    | F.col("Data.TransactionBatches").isNull()
    | (F.size("Data.TransactionBatches") == 0)
    | F.exists("Data.TransactionBatches", lambda b: b.isNull() | (F.size(b) == 0))
).count()
if bad_envelopes:
    raise ValueError(f"{bad_envelopes} document(s) without AccountID or with empty batches")
```

**Why this check comes first:** `flatten` and `explode` lose data silently.

- `flatten` returns `NULL` for the whole account if any inner array is `NULL`.
- `explode` emits no row for a `NULL` or empty array.

Without this check, a damaged document would make an entire account disappear
from Landing without any error.

#### Step 3. `flatten` + `explode`: from documents to rows

**Goal:** produce one row per nested transaction with parent and file lineage.

**Reason and need:** dbt expects a relational contract, not arrays; carrying
the envelope account enables parent/child consistency checks after expansion.

**When and why used:** after envelope validation, normalize JSON to the shape
that the CSV path already exposes before applying row-level checks.

> **[OPTIONAL EXTENSION]**
```python
transactions = (
    documents
    .select(
        F.col("Data.AccountID").alias("envelope_account_id"),
        F.explode(F.flatten("Data.TransactionBatches")).alias("tx"),
        "meta_source_file",
    )
    .select("envelope_account_id", "tx.*", "meta_source_file")
)
```

| Function | Input | Output | Effect on row count |
|---|---|---|---|
| `flatten` | `array<array<struct>>` | `array<struct>` | none; it concatenates the inner arrays of one row |
| `explode` | `array<struct>` | `struct` | one output row per array element |
| `tx.*` | `struct` | flat columns | none; it promotes the struct fields to columns |

For one account with 45 transactions in batches of 20 + 20 + 5: `flatten`
produces one array of 45 elements, `explode` produces 45 rows, and `tx.*`
turns each struct into the columns `TransactionID`, `AccountID`, `Amount`,
`Timestamp`. The envelope `AccountID` is carried along so that it can be
checked against the transaction.

**Alternatives and when to use them:**

| Function | Use when |
|---|---|
| `explode` | Every parent must have children; missing children are rejected earlier (our case) |
| `explode_outer` | A parent without children is legitimate and must still produce a row (with `NULL` children) |
| `posexplode` | The position inside the array carries meaning (line number, ordering) |
| `inline` | Shortcut for `explode` + `tx.*` on an array of structs |
| Two `explode` calls instead of `flatten` | The batch number itself is needed (explode the outer array with `posexplode`, then the inner one) |

#### Step 4. Validate rows and project the CSV contract

**Goal:** validate transaction identity and parent consistency, then project
the same columns and metadata as CSV.

**Reason and need:** nesting introduces misplaced-child errors; a compatible
output lets downstream dbt remain independent of serialization format.

**When and why used:** before the JSON table overwrite, run these checks and
then verify the selected canonical destination after loading.

> **[OPTIONAL EXTENSION]**
```python
missing = transactions.filter(
    reduce(or_, [F.col(c).isNull() | (F.trim(F.col(c)) == "") for c in REQUIRED_COLUMNS])
).count()
foreign = transactions.filter(F.col("AccountID") != F.col("envelope_account_id")).count()
duplicates = transactions.groupBy("TransactionID").count().filter("count > 1").count()
# each non-zero count raises ValueError

out = transactions.select(
    *REQUIRED_COLUMNS,
    F.lit(batch_ts).alias("meta_batch_timestamp"),
    F.lit(load_ts).alias("meta_load_timestamp"),
    "meta_source_file",
)
```

The write (`overwrite`, Delta) runs only after every check has passed.

**Why the AccountID check:** nesting introduces a new kind of error that a flat
file cannot have, a transaction placed under the wrong parent document.

#### Decision points

| Decision | Options | Choice |
|---|---|---|
| Target table | Derive from the source name as in the CSV loader | `Transaction_Ledger` -> `dbo.ld_oys_transaction_ledger`; either format overwrites the same table. Enable only one route at a time. |
| Parsing | Python on the driver (`json.loads`) or Spark reader | **Spark with an explicit schema**: it scales, and the schema is a contract |
| Duplicated `TransactionID` | Keep the latest, or fail | **Fail**: Landing does not repair the source silently. Deduplication is a deliberate downstream decision. |
| Malformed line | `PERMISSIVE`, `DROPMALFORMED`, `FAILFAST` | **`FAILFAST`** |
| Batch selection | Same as the CSV loader | **Same** (`p_batch_folder`, empty = latest folder) |

#### Best practices

1. The output column contract is the same as for CSV; only the reader differs.
   The file format is a Landing concern, and dbt must not see it.
2. Keep every leaf a string in Landing, and type in Silver.
3. Validate the parent structure before `explode`. `flatten` and `explode`
   drop data without raising an error.
4. Validate parent/child consistency (the envelope `AccountID`).
5. Write only after all checks have passed.
6. If comparing formats, use a separate controlled comparison before switching;
   the loader no longer writes a separate comparison table.
7. Refresh the SQL analytics endpoint metadata before reading a new table
   through it (see O2).

**Historical verification run (batch `2026-11-18 07:20:24`), before both
formats were changed to write the same target:**

| Table | Rows | Distinct TransactionID | SUM(Amount) | Rows only in this table |
|---|---|---|---|---|
| `ld_oys_transaction_ledger_json` | 4,840 | 4,840 | 417,485.75 | 0 |
| `ld_oys_transaction_ledger` (CSV) | 4,840 | 4,840 | 417,485.75 | 0 |

The column names and types are identical as well, so the JSON path can replace
the CSV path without changing dbt.

### Landing development boundary: manual load before orchestration

**Goal:** keep notebook development and orchestration concerns separate.

**Reason and need:** a pipeline cannot compensate for an incorrect reader or
Delta write. First make the loader understandable and independently runnable;
then add orchestration to make it repeatable and configurable.

**When and why used:** finish the manual single-entity load before L1. Add the
minimum one-Notebook pipeline first, then evolve it into the resolver, Lookup,
Filter, ForEach and format-routing design in L2.

**Minimum pipeline:** one Notebook activity that invokes the accepted loader
for one known entity and one explicit batch.

**Advanced pipeline:** one resolved batch shared by every entity, a Lookup over
`load_config.csv`, an active-row Filter, a ForEach, a CSV/JSON Switch, and an
explicit Fail branch for unsupported types. These are improvements to
operability and reuse; they are not prerequisites for beginning dbt once the
required Landing Delta source table already exists.

### Iteration L1. Create the Landing child pipeline after loader acceptance

**Goal:** invoke the accepted loader from an independently runnable pipeline.

**Reason and need:** Landing should be rerunnable without generating new raw
files; a layer-specific child makes failed ingestion recoverable on the same batch.

**When and why used:** after the complete manual loader check, create this
child after the manual load is accepted. The physical Delta table is already
sufficient to begin dbt source development; the child pipeline makes ingestion
repeatable and independently orchestrated.

1. Save the validated loader and verify its parameter cell and default Lakehouse.
2. In Fabric, create or open the intended Landing Data pipeline. The repository
  name is `pl_jb_landing_delta`; later workspace evidence calls the layer
  pipeline `pl_Landing_Delta_Core`. Verify identity rather than creating both.
3. Start with one Notebook activity referencing `nb_csv_load_source_to_ld`.
  Add string pipeline parameters for `p_root_path` and `p_batch_folder`.
  Map them to the matching notebook base parameters; pass `p_in_table_name`
  for one CSV entity. Test first with a known complete batch folder.
4. Set an explicit activity timeout and keep retries at zero until recovery
  behavior is designed. Save, run, and inspect notebook diagnostics.
5. Confirm all five tables have the requested batch timestamp, required
  columns, and expected counts. Record the run ID and selected folder.

**Acceptance:** the child loads the explicit batch without running the
generator. An invalid explicit batch fails without silently choosing latest.
Stop on failure; do not start dbt against partially loaded tables.

**Initial single-activity parameter mappings:** in the Notebook activity's
**Settings > Base parameters**, select **Add dynamic content** for each
expression below. These are the L1 teaching pipeline inputs, before L2
introduces the final `p_root_folder` and resolver-based design.

| Notebook base parameter | Type | Value | Purpose |
|---|---|---|---|
| `p_root_path` | String | `@pipeline().parameters.p_root_path` | Pass the full root, for example `Files/landing/oyster` |
| `p_batch_folder` | String | `@pipeline().parameters.p_batch_folder` | Pass the explicitly selected delivery folder |
| `p_in_table_name` | String | `Customer` | CSV file prefix for this invocation |

### After L1. Export the Landing Delta pipeline to an empty Azure Repos branch

After saving and validating the Landing Delta load pipeline, use this one-time
workflow to bring the Fabric definitions into VS Code. The new branch has one
empty root commit: it starts with no files and inherits no history from `main`.
For normal PR work, use a [feature branch based on `main`](#1-create-a-short-lived-feature-branch-and-make-a-focused-change) instead.

#### 1. Create and push the empty branch

From `C:\munka\VSCode\Projects` in PowerShell, use an existing empty
`oyster_ukrmol` folder that is not already a Git repository. The branch name
must be unused in Azure Repos.

> **[OPTIONAL EXTENSION]**
```powershell
cd oyster_ukrmol
git init
git switch --orphan miklos_jenei
git remote add origin https://pulze-azure-devops@dev.azure.com/pulze-azure-devops/Oyster/_git/Oyster
git commit --allow-empty -m "Initial commit"
git push -u origin miklos_jenei
```

#### 2. Connect Fabric and push the workspace definitions

Use the development workspace that contains the saved Landing Delta pipeline.
You need workspace Admin access to connect, a Fabric capacity assigned to the
workspace, and write access to the Azure Repos branch. Check that Fabric Git
integration is enabled. If the workspace is already connected to `main` or
another shared branch, do not switch or disconnect it for this walkthrough.

1. In Fabric, open **Workspace settings > Git integration**, select **Azure
   DevOps**, and sign in. Select organization `pulze-azure-devops`, project
   `Oyster`, repository `Oyster`, and the existing branch `miklos_jenei`.
   Leave **Folder** blank to use the branch root.
2. Select **Connect and sync**. Fabric uses the populated workspace to seed
   the empty branch. If prompted for a direction, choose **Commit to Git**
   (workspace to branch), not **Update from Git** (branch to workspace).
   Review the workspace items before syncing: the initial sync can export
   other supported items as well as the pipeline. Git stores definitions,
   not the Landing Delta table data.
3. If the initial sync already exported the pipeline, no second commit is
   needed. For any remaining intended changes, open **Source control >
   Changes**, select the pipeline and any required supported dependencies
   (such as its loader notebook), enter a message such as `Export Landing
   Delta load pipeline`, and select **Commit**. Fabric writes that commit
   directly to Azure Repos; there is no separate `git push` from VS Code.
4. In Azure DevOps **Repos > Files**, select `miklos_jenei` and verify the
   `.DataPipeline` directory contains `pipeline-content.json`. Confirm the
   pipeline is shown as **Synced** in Fabric.

See [Get started with Fabric Git integration](https://learn.microsoft.com/en-us/fabric/cicd/git-integration/git-get-started).

#### 3. Pull the exported definitions into VS Code

If you still have the directory from step 1, use the VS Code PowerShell
terminal there. The initial `git push -u` already set the upstream.

> **[OPTIONAL EXTENSION]**
```powershell
Set-Location 'C:\munka\VSCode\Projects\oyster_ukrmol'
git switch miklos_jenei
git pull --ff-only
git log -1 --oneline
code .
```

If you do not have a local checkout, you can connect to the repository from
VS Code: open the Command Palette with **Ctrl+Shift+P**, run **Git: Clone**,
and enter the Azure Repos URL below. Select the branch when prompted and open
the cloned repository folder. Alternatively, clone the branch into an unused
directory from the terminal:

> **[OPTIONAL EXTENSION]**
```powershell
Set-Location 'C:\munka\VSCode\Projects'
git clone --branch miklos_jenei --single-branch https://pulze-azure-devops@dev.azure.com/pulze-azure-devops/Oyster/_git/Oyster oyster_ukrmol
Set-Location '.\oyster_ukrmol'
git log -1 --oneline
code .
```

**Acceptance:** VS Code shows `miklos_jenei`, the latest local commit matches
the branch tip in Azure Repos, and the exported Landing Delta pipeline
definition is present locally.

### Iteration L2. Pin the batch, then make Landing config-driven

> **Current code:** the pipeline sets a date cutoff, not a pinned batch. Its
> Lookup, Filter, parallel ForEach and format Switch are in the
> [Landing pipeline definition](../../fabric-artifacts/030_Pipelines/040_Jobs/020_Landing_delta/pl_jb_landing_delta.DataPipeline/pipeline-content.json).

**Goal:** evolve the working child into the resolver, Lookup, Filter, and
sequential ForEach design, introducing one activity at a time.

**Reason and need:** per-entity selection must share one batch, and unsupported
source formats must fail; metadata should control routing, not copied pipelines.

**When and why used:** after L1 passes, use the detailed definitions in
[O2](#iteration-62-o2-decide-how-the-loader-selects-the-batch) and
[O3](#iteration-63-o3-one-pipeline-per-layer-a-config-driven-landing-load-and-a-master)
as the implementation reference now. Leave the master and DW child for later.

1. Verify the exported loader's parameter marker as shown in O2. Add the
  saved `nb_resolve_landing_batch` notebook before the loader, on success.
  Pass its exit value to the loader and prove explicit, latest, and missing
  batch cases. Resolve once; do not discover latest inside each iteration.
2. Create `Files/config/load_config.csv` with the five rows shown in O3.
  Add the Lookup with `firstRowOnly = false`; run and inspect its output.
3. Add the active-row Filter and check string comparisons against `'1'`.
  Confirm the expected five rows survive before introducing a loop.
4. Put the loader inside a ForEach, passing the current row's
  `source_object_name` as `p_in_table_name` and the resolver's shared batch.
  Retest counts and metadata after the entire loop completes.
5. Add the file-type Switch only after CSV works. Enable JSON only for the
  supported `Transaction_Ledger` source. Both formats overwrite its canonical
  table, so keep only one enabled route per entity. Use a Fail activity for
  unsupported types.
6. Run the local resolver/wiring check documented in O3, then run the child
  in Fabric. Use the separate full-batch check only after every required
  entity succeeds, not inside individual loader invocations.

**Acceptance:** every enabled canonical source uses the same selected batch;
the child fails on an unknown batch or unsupported type. A partial failure
blocks dbt; rerun Landing with the same explicit folder to restore consistency.

#### Landing pipeline expression reference

**Goal:** configure each activity with the exact input or expression it needs.

**Reason and need:** activity names, output properties, and parameter names
are executable references. Describing a Filter or ForEach without its Items
expression is not enough to reproduce the pipeline.

**When and why used:** add each row when developing the corresponding L2
activity, then inspect its resolved input/output during a test run. These
expressions come from the checked-in
[Landing pipeline definition](../../fabric-artifacts/030_Pipelines/040_Jobs/020_Landing_delta/pl_jb_landing_delta.DataPipeline/pipeline-content.json).

In the Fabric expression editor, paste the full expression including the
leading `@`. In exported JSON, it is the `value` of an object whose `type`
is `Expression`. Do not paste that JSON wrapper into the editor. Use plain
expressions, not `@{...}` string interpolation, for arrays and typed values.

| Activity | UI field / destination | Exact expression | Why it is used |
|---|---|---|---|
| `Set v_load_date` | Value for variable `v_load_date` | `@convertFromUtc(utcNow(), 'Central Europe Standard Time', 'yyyy-MM-dd HH:mm:ss')` | Record the run time in Budapest local time, not the batch identity |
| `nb_resolve_landing_batch` | Base parameter `p_root_path` | `@concat('Files/', pipeline().parameters.p_root_folder)` | Convert the pipeline's Files-relative root into the notebook path |
| `nb_resolve_landing_batch` | Base parameter `p_batch_folder` | `@coalesce(pipeline().parameters.p_batch_folder, '')` | Pass an explicit batch or an empty value for latest-folder selection |
| `Filter - active tables` | Items | `@activity('lkp_GetLoadConfig').output.value` | Supply the array returned by Lookup with `firstRowOnly = false` |
| `Filter - active tables` | Condition | `@and(equals(item().is_active, '1'), equals(item().is_active_delta, '1'))` | Keep only config rows enabled for both source and Delta loading |
| `forEach_FileLoader` | Items | `@activity('Filter - active tables').output.value` | Iterate only the filtered config rows |
| `sw_FileType` | Expression / On | `@toLower(trim(item().type))` | Normalize the current row's format before choosing a case |
| `nb_csv_load_source_to_ld` | Base parameter `p_root_path` | `@concat('Files/', pipeline().parameters.p_root_folder)` | Read from the same root as the resolver |
| `nb_csv_load_source_to_ld` | Base parameter `p_batch_folder` | `@activity('nb_resolve_landing_batch').output.result.exitValue` | Pin every CSV invocation to the single resolved batch |
| `nb_csv_load_source_to_ld` | Base parameter `p_in_table_name` | `@item().source_object_name` | CSV file prefix in the current ForEach config row |
| `nb_json_load_source_to_ld` | Base parameter `p_root_path` | `@concat('Files/', pipeline().parameters.p_root_folder)` | Read from the same root as the resolver |
| `nb_json_load_source_to_ld` | Base parameter `p_batch_folder` | `@activity('nb_resolve_landing_batch').output.result.exitValue` | Give the JSON branch the same pinned batch |
| `nb_json_load_source_to_ld` | Base parameter `p_in_table_name` | `@item().source_object_name` | JSON file prefix; currently only `Transaction_Ledger` is supported |
| `Fail - unknown type` | Fail message | `@concat('Unsupported type ''', item().type, ''' for ', item().source_object_name)` | Include the unsupported raw type and entity in the failure message |

The Switch case values `csv` and `json` are **literal strings**, not
expressions. Its default branch uses literal error code
`UNSUPPORTED_SOURCE_TYPE`. In the Fail expression, doubled single quotes
produce a quote character: a config row with type `xml` and source `Customer`
resolves to `Unsupported type 'xml' for Customer`.

`item()` means the current Filter row in the Condition and the current
ForEach row inside the Switch/notebook/Fail activities. Use the activity
names exactly as shown; changing a display name requires updating every
expression that refers to it. With all five config rows enabled, Lookup,
Filter, and ForEach should each contain five rows; both notebook branches
must receive the same resolver exit value.

**Repository versus first tutorial version:** L2 teaches a sequential loop
first. The current export has `isSequential: false`, `batchCount: 2`, and
shared notebook session tag `oyster_landing`; those are later execution
settings, not expressions. Both branches receive the same root, batch and
source-name parameters, and derive the same target for a given source. Do not
enable CSV and JSON rows for the same source concurrently.

Continue with dbt setup below. O2-O3 retain the complete pipeline snippets and
historical run evidence; later master creation reuses these tested children.
No later section introduces another loader edit.



> **DAY 3 — CORE SESSION:** make dbt connect to Fabric and parse the project with registered Landing sources. Modelling and advanced tests are follow-on tasks.

## Part I. Make dbt work before modelling anything

### Iteration 1. Create an isolated Python environment

**Goal:** install the tested dbt runtime without changing global packages.

**Reason and need:** adapter/version mismatches make results hard to reproduce;
an explicit environment keeps project commands tied to known dependencies.

**When and why used:** before project initialization or parsing, establish
the executable used for every local dbt check and mirrored by the runner.

**Change:** create a virtual environment at the repository root.
Run the following from the workspace/repository root in a PowerShell terminal.
Keep this terminal open for the later commands; activation applies to this
terminal session. In a new terminal, activate the environment again.

> **[CORE]**
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install "dbt-fabric==1.11.1" "dbt-core<1.12"
python -m pip check
dbt --version
```

If PowerShell blocks the activation script, allow it for this terminal only,
then run the activation command again:

> **[REFERENCE ONLY]**
```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned
.\.venv\Scripts\Activate.ps1
```

Activation puts `.venv\Scripts` on `PATH`, so `python` and `dbt` resolve to the
virtual environment. If you skip activation, invoke its executables explicitly:
use `..\.venv\Scripts\python.exe` and `..\.venv\Scripts\dbt.exe` from the
`dbt_oyster_path` directory, or prefix those paths with `.` from the repository
root. Use the virtual-environment Python for package installation as well.

The dependency constraints match the checked-in Fabric runner:

> **[REFERENCE ONLY]**
```text
dbt-fabric==1.11.1
dbt-core<1.12
```

**Best practice:** pin tested dependencies; do not add `packages.yml` or run
`dbt deps` before a dbt package is actually needed. The built-in tests used here
require no external package.

**Check:** dbt reports Fabric adapter 1.11.1 and a compatible core below 1.12.

### Iteration 2. Initialize the dbt project

**Goal:** establish dbt's standard project structure and profile name.

**Reason and need:** resource discovery depends on project configuration;
scaffolding gives a minimal parseable base before layer-specific changes.

**When and why used:** for a fresh learning repository only, initialize once;
in this checkout inspect the existing project instead of overwriting it.

For a fresh repository, from the repository root with `.venv` activated:

> **[CORE]**
```powershell
dbt init dbt_oyster_path
```

After activation, `dbt` resolves to `.venv\Scripts\dbt.exe`, so the short
command above is sufficient. Without activation, use
`.\.venv\Scripts\dbt.exe init dbt_oyster_path` from the repository root.
**Do not run this in the current checkout:** `dbt_oyster_path` already exists.
This command is only for scaffolding a fresh learning repository. Keep the
generated comments, resource-path settings, and example model configuration.

**Why:** scaffolding gives us standard folders without premature layer logic.

**Check:** [dbt_project.yml](../dbt_project.yml) has
`name: dbt_oyster_path` and `profile: dbt_oyster_path`.

### Iteration 3. Exclude local and generated files

**Goal:** keep environments, logs, generated output, and temporary files out of Git.

**Reason and need:** review should contain intentional source changes, not
machine-specific artifacts or accidentally captured credentials.

**When and why used:** before the first project commit, establish ignore rules
that will also keep later PR and Fabric synchronization diffs reviewable.

Add these entries to the repository ignore rules without replacing existing ones:

> **[CORE]**
```gitignore
.venv
.vscode
logs/
~$*
~WRL*.tmp
.user.yml
```

Ensure dbt's generated `target/` and `dbt_packages/` directories are also ignored
by the project's ignore rules. Do not ignore source models or snapshots.

**Why:** environments, logs, build output, and Office lock files are not source
code. Never put credentials or access tokens in Git.

### Iteration 4. Create the Fabric Warehouse and a dev profile

**Goal:** connect dbt to the intended writable development Warehouse.

**Reason and need:** the Lakehouse SQL endpoint supplies reads but is not the
dbt write target; configuration and authentication need independent verification.

**When and why used:** before source sampling or history builds, run `debug`
to prove the profile resolves and the approved network/identity can connect.

In Fabric, create a Warehouse called `dw_oyster_path` in the intended workspace.
Copy its SQL connection endpoint from Fabric; do not construct the host yourself.
The Lakehouse SQL analytics endpoint supplies landing reads, while the
**Warehouse** is the writable dbt target.

Create [profiles.yml](../profiles.yml) in the project folder. Minimal shape:

> **[REFERENCE ONLY]**
```yaml
dbt_oyster_path:
  target: dev
  outputs:
    dev:
      type: fabric
      server: "<Warehouse SQL endpoint copied from Fabric>"
      database: dw_oyster_path
      schema: oyster
      authentication: CLI
      threads: 4
```

    This is a template, not a ready-to-run profile: replace the server placeholder
    with the SQL endpoint copied from the intended development Warehouse. In this
    checkout, use the existing [profiles.yml](../profiles.yml) and do not overwrite
    it with this simplified example.

`target` and `outputs` are siblings. `dev` is inside `outputs`. The `profile`
setting in the project selects `dbt_oyster_path`; `target` selects an output.

**Adapter-specific note:** the installed dbt-fabric 1.12 uses `mssql-python`.
The current profile still contains `driver` and `port` from the exercise;
those are not the adapter fields selecting the driver/port here.

Authenticate in a terminal that can reach the Warehouse:

> **[CORE]**
```powershell
az login --allow-no-subscriptions
Set-Location .\dbt_oyster_path
dbt debug --profiles-dir .
```

The virtual environment remains active after changing directories. All
following dbt commands assume the project folder as the working directory and
use `--profiles-dir .` because the profile is stored in this project, not in
the default user-level location. Later reference commands use the explicit
`..\.venv\Scripts\dbt.exe` path so they can also run without activation.

**Check:** configuration and connection checks pass. This does not yet validate
landing permissions or prove that models can build.

### Iteration 5. Add a prod output

> **Current code:** [profiles.yml](../profiles.yml) currently contains only
> `dev`, with four threads. Production setup in this historical exercise has
> not been established by the checked-in profile.

**Goal:** describe a separate production target without executing it.

**Reason and need:** target names alone do not isolate environments; safe
defaults must not silently send production commands to development.

**When and why used:** while organizing profiles, prepare future deployment
bindings; use production only after endpoint, permissions, and isolation review.

Add `prod` alongside `dev`, not inside it:

> **[OPTIONAL EXTENSION]**
```yaml
    prod:
      type: fabric
      server: "{{ env_var('DBT_PROD_HOST', 'prod-host-not-configured.invalid') }}"
      database: "{{ env_var('DBT_PROD_DATABASE', 'dw_oyster_path') }}"
      schema: oyster
      authentication: CLI
      threads: 4
```

This is a **safer tutorial example**, not an exact copy of the current file.
Currently prod defaults to the same endpoint/database as dev. Configure real
environment separation before any production execution.

**Why the defaults:** dbt renders profile outputs even when another target is
selected. A missing required environment variable can therefore break dev.
A deliberately invalid prod host avoids accidentally connecting to dev.

**Decision:** separate Warehouses/workspaces are recommended for production.
Schema prefixes alone are not a security or deployment boundary.

> **[OPTIONAL EXTENSION]**
```powershell
$env:DBT_PROD_HOST = "<production Warehouse SQL endpoint>"
$env:DBT_PROD_DATABASE = "<production Warehouse database>"
# Run only after verifying these point to the intended production environment:
..\.venv\Scripts\dbt.exe debug --target prod --profiles-dir .
```

### Iteration 6. Give snapshots a shared Bronze schema

**Goal:** define one schema default for all project snapshots.

**Reason and need:** repeated per-entity settings drift; resource defaults
belong in the project rather than mixed into table declarations.

**When and why used:** before declaring snapshots, establish the destination
that the schema-naming macro will resolve for each environment.

Append to [dbt_project.yml](../dbt_project.yml), retaining all existing settings:

> **[OPTIONAL EXTENSION]**
```yaml
snapshots:
  dbt_oyster_path:
    +schema: bronze
```

**Why:** one shared configuration applies to every snapshot. Do not repeat the
same setting on four entities.

**Important distinction:** the project file configures resource defaults.
Table declarations and column tests belong in resource YAML files, not as table
definitions inside `dbt_project.yml`.

### Iteration 7. Make custom schemas environment-aware

**Goal:** resolve development and production layer names consistently.

**Reason and need:** dbt's default custom-schema behavior differs from this
project's naming contract; one macro makes the override explicit.

**When and why used:** before creating resources, parse and inspect resolved
schemas so snapshots and later Silver/Gold models land where intended.

Create [generate_schema_name.sql](../macros/generate_schema_name.sql):

> **[OPTIONAL EXTENSION]**
```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- elif target.name | lower == 'prod' -%}
        {{ custom_schema_name | trim | lower }}
    {%- else -%}
        {{ target.name | trim | lower }}_{{ custom_schema_name | trim | lower }}
    {%- endif -%}
{%- endmacro %}
```

| Target | Custom schema | Result |
|---|---|---|
| dev | bronze | dev_bronze |
| prod | bronze | bronze |
| either | absent | profile's `schema`, currently oyster |

**Decision:** we chose `target.name` as the environment parameter and no prefix
for prod. The default dbt schema naming convention is intentionally overridden.

**Check:** `dbt parse --profiles-dir .` passes. After resources exist, inspect
their resolved schema in `target/manifest.json`.

## Part III. Describe the data, then add checks

### Iteration 10. Register all five source tables, without columns or tests

> **Current code:** the
> [source YAML](../models/000_source/src_landing_delta_core.yml) registers
> four active sources and one disabled-by-default address source. See the
> [source mapping](#3-configure-and-run-dbt).

**Goal:** create source YAML containing only the five logical-to-physical mappings.

**Reason and need:** prove dbt can name and read the inputs before adding
field documentation or enforcing data assumptions.

**When and why used:** after Landing pipeline acceptance and dbt connection,
use `source()` as the stable dependency interface for every downstream resource.

For a fresh learning project, a source file could start like this. The block is
illustrative, not the current project's source configuration; do not create a
second source file from it in this checkout.

> **[REFERENCE ONLY]**
```yaml
version: 2

sources:
  - name: landing
    database: "{{ env_var('DBT_LANDING_DATABASE', 'lh_oyster_path') }}"
    schema: dbo
    tables:
      - name: customer
        identifier: ld_oys_customer
      - name: customer_address
        identifier: ld_oys_customeradress
      - name: account
        identifier: ld_oys_account
      - name: debitcard
        identifier: ld_oys_debitcard
      - name: transaction_ledger
        identifier: ld_oys_transaction_ledger
```

**Why:** first establish that dbt can name and resolve the inputs. A source
declaration does not create its table.

`name` is dbt's logical name; `identifier` is the physical table. For example:

> **[CORE]**
```sql
select *
from {{ source('landing_delta_core', 'customer') }}
```

resolves to `[lh_oyster_path].[dbo].[ld_oys_customer]`.

Run the following from the `dbt_oyster_path` project directory, after activating
`.venv` and authenticating to the intended development Warehouse:

> **[CORE]**
```powershell
dbt ls --resource-type source --profiles-dir .
dbt show --inline "select top 5 * from {{ source('landing_delta_core', 'customer') }}" --profiles-dir .
```

**Check:** four active sources are discovered and the live sample read succeeds.
`dbt show --select` selects executable nodes, so use `--inline` to sample a source.

### Iteration 11. Add column names and descriptions to all sources

**Goal:** extend the working source declarations with fields and meaning only.

**Reason and need:** key and measure semantics should be reviewed before
tests encode them; names alone do not explain what a source value represents.

**When and why used:** after table discovery and sampling pass, document the
contract used by snapshot attribute selection and Silver conversion design.

Under each table, add its business columns. Initially, do not add tests.

| Source | Business columns |
|---|---|
| customer | CustomerID, FirstName, LastName |
| customer_address | AddressID, CustomerID, AddressType, Country, PostalCode, City, Street, HouseNumber |
| account | AccountID, CustomerID, Balance |
| debitcard | CardID, AccountID, CardTier, IsActive |
| transaction_ledger | TransactionID, AccountID, Amount, Timestamp |

Example addition under `customer`:

> **[OPTIONAL EXTENSION]**
```yaml
        description: Customer master data. Current full state, one row per customer.
        columns:
          - name: CustomerID
            description: Business key of the customer.
          - name: FirstName
          - name: LastName
```

**Why:** clarify meaning and keys before enforcing assumptions.
Preserve source spelling and case. In particular, the address CSV prefix is
`CustomerAdress`, while its logical dbt source is `customer_address`.

### Iteration 12. Document types for all columns

**Goal:** add documented SQL endpoint types without changing source values.

**Reason and need:** readers need to distinguish raw text from timestamps;
YAML metadata is documentation, not a cast or an enforced physical schema.

**When and why used:** after field descriptions, compare with the endpoint
schema and use the result to plan explicit downstream conversions.

Add `data_type: varchar(8000)` to business fields and filename metadata.
Use `datetime2(6)` for load timestamps.

> **[OPTIONAL EXTENSION]**
```yaml
          - name: Amount
            data_type: varchar(8000)
            description: Money. Cast to decimal(18,2) in Silver.
          - name: meta_load_timestamp
            data_type: datetime2(6)
          - name: meta_source_file
            data_type: varchar(8000)
```

**Why:** the YAML documents what the SQL endpoint exposes. It does not cast the
Spark data, enforce source types, or prove that a live column is `varchar(8000)`.
Inspect the SQL endpoint schema to confirm actual physical types.

> **[OPTIONAL EXTENSION]**
```powershell
..\.venv\Scripts\dbt.exe parse --profiles-dir .
```



> **DAY 4 — CORE SESSION:** build one customer snapshot and verify its current/history behaviour. Other snapshots, ledger accumulation, and broader test coverage are extensions.

## Part V. Turn source assumptions into dbt tests

### Iteration 19. Add key tests to every source

**Goal:** enforce unique and non-NULL business identifiers in persisted Landing.

**Reason and need:** loader checks cover one writer, while dbt tests protect
the contract against other writers and identify unsafe snapshot inputs.

**When and why used:** only after tables and fields are described, run these
checks before history writes and on every later ingestion acceptance.

Under the business key column of each table:

> **[OPTIONAL EXTENSION]**
```yaml
          - name: CustomerID
            data_type: varchar(8000)
            description: Business key of the customer.
            data_tests:
              - unique
              - not_null
```

Apply identically to `AddressID`, `AccountID`, `CardID`, and `TransactionID`.
That is **one change introducing ten tests**, not ten development iterations.

**Why both layers check keys:** loader checks protect this ingestion route; dbt
tests document assumptions and protect against other writers.
`not_null` does not reject blank strings, and neither test trims whitespace.

### Iteration 20. Add one cross-table batch test

**Goal:** detect different observed batch timestamps across the five sources.

**Reason and need:** individually valid keys do not prove the tables belong
to one delivery; mixed batches can produce incorrect history and joins.

**When and why used:** after source key tests, gate Bronze writes following
the full Landing child, especially when ingestion runs one entity at a time.

Create [assert_landing_single_batch.sql](../tests/landing/assert_landing_single_batch.sql):

> **[OPTIONAL EXTENSION]**
```sql
with batches as (
    select distinct meta_batch_timestamp from {{ source('landing', 'customer') }}
    union
    select distinct meta_batch_timestamp from {{ source('landing', 'customer_address') }}
    union
    select distinct meta_batch_timestamp from {{ source('landing', 'account') }}
    union
    select distinct meta_batch_timestamp from {{ source('landing', 'debitcard') }}
    union
    select distinct meta_batch_timestamp from {{ source('landing', 'transaction_ledger') }}
)
select meta_batch_timestamp
from batches
where (select count(*) from batches) > 1
```

**Why:** a singular dbt test can express a rule across tables. Returning any rows
means failure; default severity is `error`.

**Limits:** it does not detect an empty table contributing no timestamp, or a
single shared NULL timestamp. It also does not prove that extraction was
transactionally consistent. Row-count and timestamp-not-null checks are future
improvements, not implemented guarantees.

> **[OPTIONAL EXTENSION]**
```powershell
..\.venv\Scripts\dbt.exe test --select source:landing assert_landing_single_batch --profiles-dir .
```

**Check:** eleven landing tests pass.

**Decision:** defer relationship tests to Silver, where key normalization and
orphan-handling rules are defined. This does not mean every orphan is acceptable.

### Iteration 21. Add one source-level freshness policy

**Goal:** measure delivery recency using shared source configuration.

**Reason and need:** valid but stale data can still mislead consumers;
batch observation time prevents an old replay from appearing newly extracted.

**When and why used:** once batch metadata exists, run freshness separately
before builds when the delivery SLA requires a recency gate.

Under `landing`, after `schema: dbo`:

> **[OPTIONAL EXTENSION]**
```yaml
    config:
      loaded_at_field: meta_batch_timestamp
      freshness:
        warn_after: {count: 24, period: hour}
        error_after: {count: 48, period: hour}
```

**Why:** source-level configuration is inherited by all tables. Batch time
prevents reloading an old extract from looking fresh merely because the loader
ran today.

**Decision:** 24/48 hours suits the exercise's daily schedule, not all workloads.
`meta_load_timestamp` would instead measure ingestion recency.

> **[OPTIONAL EXTENSION]**
```powershell
..\.venv\Scripts\dbt.exe source freshness --profiles-dir .
```

Freshness is separate from `dbt test` and is not automatically executed by
`dbt build`. It checks the newest timestamp, not every row, and cannot prove that
no delivery was missed or that batches were processed in order.

## Part VI. Introduce SCD2 history, then improve it

### Iteration 22. Start with one minimal customer snapshot

> **Current code:** [b_oys_customer_history](../snapshots/b_oys_customer_history.sql)
> checks first and last name, invalidates missing keys and uses a `9999-12-31`
> current-row end value. Its history reflects observed dbt runs.

**Goal:** declare Customer's key and business attributes for check-based SCD2.

**Reason and need:** the source lacks a reliable row update timestamp;
explicit attribute comparison avoids versions driven only by load metadata.

**When and why used:** after Landing gates pass, develop one snapshot first;
settle sentinel and delete behavior before executing its initial history load.

The following YAML is an instructional intermediate for a fresh project. The
current checkout defines this snapshot in
[b_oys_customer_history.sql](../snapshots/b_oys_customer_history.sql), so do
not create a second snapshot from this example.

> **[REFERENCE ONLY]**
```yaml
snapshots:
  - name: b_oys_customer
    relation: source('landing', 'customer')
    config:
      unique_key: CustomerID
      strategy: check
      check_cols: [FirstName, LastName]
```

This is an instructional intermediate version; do not execute it. The current
snapshot SQL already defines the key, check columns, delete behavior, and
current-row sentinel.

To run the existing customer snapshot, from `dbt_oyster_path` with the
development profile active and the intended Landing data ready:

> **[CORE]**
```powershell
dbt snapshot --select b_oys_customer_history --profiles-dir .
```

**Why `check`:** the source has no reliable per-row modification timestamp.
`meta_batch_timestamp` changes for every extract; it is not such a timestamp.

**Why explicit columns:** `check_cols: all` would compare ingestion metadata and
produce artificial versions every load. Extra source columns can be stored, but
do not become change-driving attributes until added deliberately.

**Decision:** use the `timestamp` strategy when a reliable source update
timestamp advances for every relevant change. YAML snapshots are supported here;
SQL snapshot blocks remain another valid form, not something inherently broken.

### Iteration 23. Choose a consistent current-row representation

**Goal:** define the open-ended validity sentinel for every snapshot.

**Reason and need:** consistent current-row filters simplify validation and
downstream joins; changing the convention later requires a data migration.

**When and why used:** before the first snapshot run, establish the end-date
contract reused by current-key tests and Silver history projections.

Add one shared project setting before the first live run:

> **[OPTIONAL EXTENSION]**
```yaml
snapshots:
  dbt_oyster_path:
    +schema: bronze
    +dbt_valid_to_current: "cast('9999-12-31' as datetime2(6))"
```

**Why:** current rows are easy to select consistently. An alternative is dbt's
default NULL end date. Do not switch representation on populated snapshots
without planning the migration of existing rows and downstream filters.

### Iteration 24. Use batch observation time for changed versions

**Goal:** timestamp changed versions using the extract observation time.

**Reason and need:** dbt execution time may differ from the observed delivery;
historical interpretation needs an explicit time basis and ordering constraints.

**When and why used:** before snapshot execution, configure `updated_at` and
use ordered batches for later temporal dimension lookups.

Add under the customer snapshot's `config`:

> **[OPTIONAL EXTENSION]**
```yaml
      updated_at: meta_batch_timestamp
```

The installed `check` strategy accepts `updated_at`; this does not change it into
the timestamp strategy. Business values still decide whether a row changed.

**Decision:** batch time captures the extract observation rather than the dbt
execution time. Run time is simpler if observation-time reconstruction is not
required.

**Critical constraints:**

- Process observations in order. Never replay an older changed batch directly
  into a populated snapshot.
- Changed data must not reuse an old batch timestamp.
- Freshness does not enforce either rule.
- In the installed Fabric snapshot macros, hard-delete events use snapshot run
  time even when updates use batch time. Reappearance after deletion therefore
  needs care: its batch time must not precede the deletion observation.
- Unchanged rows retain metadata from their last stored version; snapshot
  metadata is not a log of every successful load.

### Iteration 25. Make disappeared entities explicit

**Goal:** preserve missing full-state keys as deletion versions.

**Reason and need:** leaving disappeared rows active hides source deletions;
tombstones make absence observable without discarding prior versions.

**When and why used:** only for validated complete extracts, configure this
before first execution; later consumers must distinguish deletion from inactivity.

Add under snapshot `config`:

> **[OPTIONAL EXTENSION]**
```yaml
      hard_deletes: new_record
```

| Setting | Meaning |
|---|---|
| ignore | Missing keys stay current |
| invalidate | Close the previous version, no current tombstone |
| new_record | Close the previous version and create a deletion version |

**Decision:** complete current-state extracts justify `new_record`. Never infer
deletion from a partial event batch. In this adapter, `dbt_is_deleted` is text
`'True'`/`'False'`, not a SQL boolean.

The resulting customer config is:

> **[OPTIONAL EXTENSION]**
```yaml
snapshots:
  - name: b_oys_customer
    description: SCD2 observed history of landing.customer.
    relation: source('landing', 'customer')
    config:
      unique_key: CustomerID
      strategy: check
      check_cols: [FirstName, LastName]
      updated_at: meta_batch_timestamp
      hard_deletes: new_record
```

**Terminology:** a dbt snapshot reads source state but stores detected versions.
It is not a complete physical copy of every row for every batch.

### Iteration 27. Apply the snapshot pattern to the other three entities

**Goal:** add address, account, and card snapshots using the settled pattern.

**Reason and need:** the algorithm is shared, but each entity has its own
stable key and change-driving fields that must be declared deliberately.

**When and why used:** after Customer's configuration is complete, expand
the same YAML and verify all four resources before the Bronze baseline run.

Append to the same snapshot YAML:

> **[OPTIONAL EXTENSION]**
```yaml
  - name: b_oys_customer_address
    description: SCD2 history of landing.customer_address.
    relation: source('landing', 'customer_address')
    config:
      unique_key: AddressID
      strategy: check
      check_cols: [CustomerID, AddressType, Country, PostalCode, City, Street, HouseNumber]
      updated_at: meta_batch_timestamp
      hard_deletes: new_record

  - name: b_oys_account
    description: SCD2 history of landing.account.
    relation: source('landing', 'account')
    config:
      unique_key: AccountID
      strategy: check
      check_cols: [CustomerID, Balance]
      updated_at: meta_batch_timestamp
      hard_deletes: new_record

  - name: b_oys_debitcard
    description: SCD2 history of landing.debitcard.
    relation: source('landing', 'debitcard')
    config:
      unique_key: CardID
      strategy: check
      check_cols: [AccountID, CardTier, IsActive]
      updated_at: meta_batch_timestamp
      hard_deletes: new_record
```

**Why one iteration:** the algorithm is unchanged; only keys and attributes
differ. No separate SQL models are required for these snapshot tables.

> **[OPTIONAL EXTENSION]**
```powershell
..\.venv\Scripts\dbt.exe ls --resource-type snapshot --profiles-dir .
```

**Check:** four snapshots discovered, targeting `dev_bronze` in dev.

## Part VII. Treat immutable transaction events differently

### Iteration 28. Choose event accumulation instead of SCD2

> **Current code:** this is a historical design decision, not the current
> implementation. [b_oys_transaction](../models/010_bronze/b_oys_transaction.sql)
> is rebuilt as a table and
> [b_oys_transaction_history](../snapshots/b_oys_transaction_history.sql)
> is a check-strategy snapshot; there is no incremental ledger model here.

**Goal:** choose immutable-event storage semantics for transactions.

**Reason and need:** an event is not another account version; treating stable
recurring IDs as new events would duplicate the deterministic sample.

**When and why used:** before writing the ledger model, establish the identity
and correction contract that justifies append plus an existing-ID filter.

We deliberately kept the transaction ledger incremental after comparing:

| Approach | Correct when |
|---|---|
| Append | Events are immutable; corrections are separate events |
| Merge | Existing rows may change; only latest values are required |
| Snapshot | Existing rows may change; observed versions must be retained |
| Full rebuild | All necessary history is available and rebuild cost is acceptable |

**Generator finding:** it uses a fixed random seed and fixed anchor date, resets
IDs to the same start, and regenerates the same sample events. Those recurring
IDs are not new events requiring new IDs. We chose to keep that deterministic
behaviour.

Changing the anchor date, seed, or upstream generation can break that identity
assumption. New business events need globally stable, non-reused event IDs.

### Iteration 29. Add append with an existing-ID filter

**Goal:** insert transactions only when their IDs are absent from the ledger.

**Reason and need:** append alone repeats recurring input; ID-based filtering
also accepts late events that a timestamp watermark might exclude.

**When and why used:** after agreeing immutability, implement the incremental
model and use it for sequential initial and recurring Bronze event loads.

Create [b_oys_transaction_ledger.sql](../models/010_Bronze/b_oys_transaction_ledger.sql).
At this iteration its config does not yet include the later full-refresh guard:

> **[OPTIONAL EXTENSION]**
```sql
{{ config(
    materialized='incremental',
    incremental_strategy='append',
    schema='bronze',
    alias='b_oys_transaction_ledger'
) }}

with source_transactions as (
    select *
    from {{ source('landing', 'transaction_ledger') }}
)

select source_transactions.*
from source_transactions

{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} as existing
    where existing.TransactionID = source_transactions.TransactionID
)
{% endif %}
```

**Why:** append alone would duplicate recurring inputs. The filter skips
already-loaded IDs. It also allows late-arriving events with old business times;
there is no maximum-timestamp watermark excluding them.

**Limits:** no automatic uniqueness enforcement; duplicate new IDs in the input
can both be inserted. Concurrent writers can race. Run landing tests first and
serialize ledger writes. Checking IDs against a growing target still costs
query work, even though it avoids rewriting old events.

### Iteration 30. Protect accumulated events from accidental full refresh

**Goal:** prevent a routine dbt full refresh from rebuilding the ledger.

**Reason and need:** latest Landing may contain only part of accumulated
event history; an unrestricted rebuild could erase retained transactions.

**When and why used:** before the first ledger execution, set the guard;
recovery and schema migration must remain separately reviewed operations.

Add to the model's `config`:

> **[OPTIONAL EXTENSION]**
```sql
    full_refresh=false,
```

**Why:** current landing is not a complete archive. A rebuild from just the
latest batch may discard older accumulated transactions.

This makes the model ignore `--full-refresh`; it does not prevent manual table
deletion. A deliberate recovery requires a planned rebuild from retained files
and controlled replay, not simply removing the guard and running the latest batch.

### Iteration 31. Detect same-ID/different-values conflicts

**Goal:** fail when an incoming existing ID carries different business values.

**Reason and need:** the append filter would otherwise silently ignore a
correction and conceal a violation of the agreed immutable-event contract.

**When and why used:** after the ledger exists, run this explicitly before
every subsequent append; its dependency does not make normal build a pre-load gate.

Create [assert_transaction_events_immutable.sql](../tests/bronze/assert_transaction_events_immutable.sql):

> **[OPTIONAL EXTENSION]**
```sql
select incoming.TransactionID
from {{ source('landing', 'transaction_ledger') }} as incoming
inner join {{ ref('b_oys_transaction_ledger') }} as stored
    on incoming.TransactionID = stored.TransactionID
where exists (
    select incoming.AccountID, incoming.Amount, incoming.[Timestamp]
    except
    select stored.AccountID, stored.Amount, stored.[Timestamp]
)
```

**Why:** append otherwise silently ignores corrected existing IDs. `EXCEPT`
provides NULL-aware comparison without substituting a fake business value.
Comparison still follows the Warehouse's string/collation semantics; it is not
a byte-for-byte raw payload audit.

**Execution rule:** after initial table creation, run this test explicitly
before subsequent ledger loads, and stop if it fails. Its `ref` dependency means
a normal `dbt build` does not turn it into a pre-load gate automatically.

## Part VIII. Test the stored history

### Iteration 32. Add generic snapshot version tests to all four snapshots

**Goal:** validate non-NULL business keys and unique, non-NULL version IDs.

**Reason and need:** business keys repeat across valid history; the version
identifier, not the historical business key, must be globally unique per snapshot.

**When and why used:** once all snapshots are declared, attach tests in their
resource YAML and run them after initial and recurring history writes.

Under each snapshot, alongside `config`, add `columns`:

> **[OPTIONAL EXTENSION]**
```yaml
    columns:
      - name: CustomerID
        data_tests:
          - not_null
      - name: dbt_scd_id
        data_tests:
          - unique
          - not_null
```

Substitute `AddressID`, `AccountID`, or `CardID` as appropriate.
This shared change introduces twelve tests.

**Why:** historical business keys repeat by design. Do not add a plain
business-key `unique` test across all snapshot versions. `dbt_scd_id` identifies
the version row.

### Iteration 33. Check that each snapshot key has at most one current version

**Goal:** reject multiple open-ended rows for the same entity business key.

**Reason and need:** unique version IDs do not prevent duplicate current
states; consumers need a single current version, including deletion tombstones.

**When and why used:** add this shared singular test before accepting Bronze;
rerun it after snapshots to detect invalid current-state history.

Create [assert_bronze_current_keys_unique.sql](../tests/bronze/assert_bronze_current_keys_unique.sql):

> **[OPTIONAL EXTENSION]**
```sql
with current_versions as (
    select 'customer' as entity_name, cast(CustomerID as varchar(8000)) as business_key
    from {{ ref('b_oys_customer') }}
    where dbt_valid_to = cast('9999-12-31' as datetime2(6))

    union all
    select 'customer_address', cast(AddressID as varchar(8000))
    from {{ ref('b_oys_customer_address') }}
    where dbt_valid_to = cast('9999-12-31' as datetime2(6))

    union all
    select 'account', cast(AccountID as varchar(8000))
    from {{ ref('b_oys_account') }}
    where dbt_valid_to = cast('9999-12-31' as datetime2(6))

    union all
    select 'debitcard', cast(CardID as varchar(8000))
    from {{ ref('b_oys_debitcard') }}
    where dbt_valid_to = cast('9999-12-31' as datetime2(6))
)
select entity_name, business_key, count(*) as current_row_count
from current_versions
group by entity_name, business_key
having business_key is null or count(*) > 1
```

A current deletion tombstone counts too. The invariant is “at most one current
version,” not “at most one current non-deleted version.”

**Limit:** this test does not detect missing current rows, invalid date ranges,
overlapping historical intervals, or out-of-order input.

### Iteration 34. Add ledger output-key tests

**Goal:** validate transaction identity in the accumulated ledger itself.

**Reason and need:** input tests and the append filter cannot guarantee
target uniqueness under every duplicate-input or concurrent-write scenario.

**When and why used:** after declaring the ledger model, document its output
contract and check it after every append before downstream consumption.

Create [the Bronze model YAML](../models/010_Bronze/_bronze__models.yml):

> **[OPTIONAL EXTENSION]**
```yaml
version: 2

models:
  - name: b_oys_transaction_ledger
    description: Append-only transaction events captured from landing.
    columns:
      - name: TransactionID
        data_tests:
          - unique
          - not_null
```

The current file also documents full-refresh and pre-load immutability rules.
The ledger key is unique across its stored events, unlike an SCD2 business key.

**Expected final inventory:** 5 sources, 4 snapshots, 1 model, 27 data tests.
Freshness checks are separate from that data-test count.

## Part IX. Execute deliberately and observe the outcome

### Iteration 35. Create all five Bronze tables

**Goal:** execute the first gated snapshot and ledger build in development.

**Reason and need:** parsing does not create or validate stored history;
ordered commands connect approved Landing data to tested Bronze outputs.

**When and why used:** after all source/history configuration and tests exist,
establish the baseline required for repeat-run and genuine-change demonstrations.

Run the generator and loader in Fabric with the correct Lakehouse attached.
For recurring event ingestion, process every required delivery, not merely
whatever folder happens to be greatest when the pipeline runs.

From the project directory, execute each command separately and stop on failure:

> **[OPTIONAL EXTENSION]**
```powershell
..\.venv\Scripts\dbt.exe debug --profiles-dir .
..\.venv\Scripts\dbt.exe source freshness --profiles-dir .
..\.venv\Scripts\dbt.exe test --select source:landing assert_landing_single_batch --profiles-dir .
..\.venv\Scripts\dbt.exe snapshot --profiles-dir .
..\.venv\Scripts\dbt.exe run --select b_oys_transaction_ledger --profiles-dir .
..\.venv\Scripts\dbt.exe test --profiles-dir .
```

For **subsequent** runs, insert this command before the ledger `run`:

> **[OPTIONAL EXTENSION]**
```powershell
..\.venv\Scripts\dbt.exe test --select assert_transaction_events_immutable --profiles-dir .
```

It cannot run before the ledger table exists for the first time.
Plainly pasting all commands into PowerShell does not stop on native executable
failure. Run manually one by one, or gate a script explicitly:

> **[OPTIONAL EXTENSION]**
```powershell
& ..\.venv\Scripts\dbt.exe source freshness --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw "Freshness failed; stopping before Bronze writes." }
```

Apply the same exit-code check after each automated step. Prevent overlapping
pipeline runs and concurrent landing replacements while dbt is reading.

**Expected first-run results:**

- Four snapshot tables and one incremental ledger exist in `dev_bronze`.
- Snapshot rows are current, with `dbt_is_deleted = 'False'`.
- Current snapshot end dates use the sentinel.
- All 27 data tests pass.

### Iteration 36. Inspect rather than trusting a green command

**Goal:** inspect persisted validity, deletion flags, and ledger cardinality.

**Reason and need:** successful execution is not an explanation of the data;
direct inspection verifies the intended history representation.

**When and why used:** immediately after the baseline build, record evidence
that will make later repeat-run and change tests falsifiable.

In the Warehouse SQL editor, for a dev target:

> **[OPTIONAL EXTENSION]**
```sql
select CustomerID, FirstName, LastName,
       meta_batch_timestamp, dbt_valid_from, dbt_valid_to, dbt_is_deleted
from dev_bronze.b_oys_customer
order by CustomerID, dbt_valid_from;

select count(*) as row_count,
       count(distinct TransactionID) as distinct_ids
from dev_bronze.b_oys_transaction_ledger;
```

Use `bronze` instead of `dev_bronze` only when intentionally inspecting prod.
Check all four snapshot tables, not only customer.

### Iteration 37. Prove repeat-run safety without changing data

**Goal:** demonstrate that repeated identical business input adds no rows.

**Reason and need:** retries and recurring extracts must not manufacture
snapshot versions or duplicate events merely because ingestion metadata changed.

**When and why used:** after recording the baseline, compare counts across
sequential reruns before relying on recurring orchestration.

**Starting point:** deterministic data is already loaded into the Lakehouse
Delta tables. Do not clear landing or Bronze. Existing data is exactly what
allows us to test repeat-run behaviour.

First establish a successful Bronze baseline using iteration 35. If the ledger
already exists, run its immutability test before loading it. Record all five
counts in the dev Warehouse SQL editor:

> **[OPTIONAL EXTENSION]**
```sql
select 'customer' as entity, count(*) as stored_rows
from dev_bronze.b_oys_customer
union all
select 'customer_address', count(*)
from dev_bronze.b_oys_customer_address
union all
select 'account', count(*)
from dev_bronze.b_oys_account
union all
select 'debitcard', count(*)
from dev_bronze.b_oys_debitcard
union all
select 'transaction_ledger', count(*)
from dev_bronze.b_oys_transaction_ledger;
```

These are total stored rows, including historical snapshot versions, not only
current rows. Keep the results for comparison.

Now run the deterministic generator and loader again. A new delivery folder
and new ingestion metadata should not change the business values. Execute
these commands from the dbt project directory, one at a time, stopping on failure:

> **[OPTIONAL EXTENSION]**
```powershell
..\.venv\Scripts\dbt.exe source freshness --profiles-dir .
..\.venv\Scripts\dbt.exe test --select source:landing assert_landing_single_batch --profiles-dir .
..\.venv\Scripts\dbt.exe test --select assert_transaction_events_immutable --profiles-dir .
..\.venv\Scripts\dbt.exe snapshot --profiles-dir .
..\.venv\Scripts\dbt.exe run --select b_oys_transaction_ledger --profiles-dir .
..\.venv\Scripts\dbt.exe test --profiles-dir .
```

Rerun the count query and compare it with the baseline.

**Expected:** no extra snapshot versions and no extra ledger events. Unchanged
snapshot metadata remains unchanged too.

**Why:** snapshots compare explicit business columns rather than load metadata;
the ledger filters out IDs already present. An additional useful check is to
rerun dbt against the exact same landing batch without rerunning the generator
or loader. Counts must remain unchanged in that case too.

This proves the tested sequential repeat case, not exactly-once delivery under
concurrent writers or arbitrary failures. It does not yet prove that genuine
changes or new events are captured.

### Iteration 37a. Demonstrate history and incremental append by editing Landing Delta

**Goal:** change customer `1001`'s surname directly in the source Delta table
and insert one new transaction, then observe their different Bronze effects.

**Reason and need:** snapshots compare queryable source state, not CSV files.
A direct source update demonstrates that an attribute change creates an SCD2
version, while a new immutable transaction ID is appended once to the ledger.

**When and why used:** after the snapshots and ledger exist and Iteration 37
passes, use this optional exercise in an isolated development environment.
It is an alternative to the generator-based exercise in Iteration 38, not
a production ingestion procedure or a request to change live data now.

Do not rerun the generator, loader, or master during the exercise: a Landing
overwrite would erase the manual changes before dbt reads them. Pause other
writers. Run the mutation snippets in a **Fabric Spark notebook** attached
to the development `lh_oyster_path`, not in the Lakehouse SQL analytics
endpoint (which is read-only) or the Warehouse. Keep raw files unchanged.

#### Step 37a.1. Record the baseline and choose the demonstration identity

**Goal:** prove the target customer/account exist and the new event ID is unused.

**Reason and need:** an update matching no row proves nothing, and reusing an
event ID would test immutability conflict rather than incremental insertion.

**When and why used:** before any mutation, record the counts from Iteration 37
and run this read-only T-SQL in the development Warehouse SQL editor:

> **[OPTIONAL EXTENSION]**
```sql
select CustomerID, LastName, dbt_valid_from, dbt_valid_to, dbt_is_deleted
from dev_bronze.b_oys_customer
where CustomerID = '1001'
order by dbt_valid_from;

select CustomerID, LastName, meta_batch_timestamp
from lh_oyster_path.dbo.ld_oys_customer
where CustomerID = '1001';

select AccountID, CustomerID
from lh_oyster_path.dbo.ld_oys_account
where AccountID = '2001' and CustomerID = '1001';

select 'landing' as layer, count(*) as existing_demo_events
from lh_oyster_path.dbo.ld_oys_transaction_ledger
where TransactionID = 'DEMO_TX_1001_001'
union all
select 'bronze', count(*)
from dev_bronze.b_oys_transaction_ledger
where TransactionID = 'DEMO_TX_1001_001';
```

Proceed only when Landing has exactly one customer `1001`, its current
non-deleted Bronze version agrees with Landing, its surname is not already
`TutorialSurname`, account `2001` belongs to it, and both event counts are zero.
Otherwise stop and select an intentional different surname or unused event ID
consistently throughout the exercise; do not alter an existing event.

The snippets use `2026-11-20 12:00:00` as an **example UTC demonstration
observation time**. Before running them, replace this literal everywhere with
one real UTC time strictly later than all existing Landing batch timestamps
and the latest Bronze validity start (including any deletion observation).
Inspect all five sources and four snapshots, not only customer `1001`.
Do not choose a future time or reuse an earlier observation for changed data.

#### Step 37a.2. Advance the shared demonstration observation time

**Goal:** keep all five sources on one later observation before changing a value.

**Reason and need:** `updated_at: meta_batch_timestamp` controls snapshot
boundaries. Keeping the old time could create a zero-length version; changing
only Customer's timestamp would fail the cross-table batch test.

**When and why used:** before the surname update, run this Spark SQL cell.
The five commits are not atomic: if any update fails, stop and complete the
same timestamp alignment before running dbt.

> **[OPTIONAL EXTENSION]**
```sql
%%sql
SET spark.sql.session.timeZone=UTC;

UPDATE dbo.ld_oys_customer
SET meta_batch_timestamp = CAST('2026-11-20 12:00:00' AS TIMESTAMP),
  meta_load_timestamp = CAST('2026-11-20 12:00:00' AS TIMESTAMP);

UPDATE dbo.ld_oys_customeradress
SET meta_batch_timestamp = CAST('2026-11-20 12:00:00' AS TIMESTAMP),
  meta_load_timestamp = CAST('2026-11-20 12:00:00' AS TIMESTAMP);

UPDATE dbo.ld_oys_account
SET meta_batch_timestamp = CAST('2026-11-20 12:00:00' AS TIMESTAMP),
  meta_load_timestamp = CAST('2026-11-20 12:00:00' AS TIMESTAMP);

UPDATE dbo.ld_oys_debitcard
SET meta_batch_timestamp = CAST('2026-11-20 12:00:00' AS TIMESTAMP),
  meta_load_timestamp = CAST('2026-11-20 12:00:00' AS TIMESTAMP);

UPDATE dbo.ld_oys_transaction_ledger
SET meta_batch_timestamp = CAST('2026-11-20 12:00:00' AS TIMESTAMP),
  meta_load_timestamp = CAST('2026-11-20 12:00:00' AS TIMESTAMP);
```

This deliberately creates a **synthetic teaching observation** in Landing,
not a newly extracted raw batch. The metadata is assigned for the exercise;
it no longer describes an unmodified file-to-table load. Retain the original
batch identity, these SQL statements, and the chosen time in your exercise
notes. Do not rename raw folders or claim a corresponding CSV delivery exists.
Unchanged business attributes will not create snapshot versions merely
because all five tables now carry new ingestion metadata.

#### Step 37a.3. Update the surname and insert one new transaction

**Goal:** introduce one descriptive change and one new immutable event.

**Reason and need:** these minimal mutations isolate SCD2 versioning from
incremental accumulation; explicit columns retain the Landing text contract.

**When and why used:** after timestamp alignment, run the following Spark SQL
cell. The source-file marker identifies manual SQL, not a fictitious CSV file.
The `NOT EXISTS` guard makes repeating this insertion a no-op; it does not
protect against concurrent writers, so keep the exercise serialized.

> **[OPTIONAL EXTENSION]**
```sql
%%sql
UPDATE dbo.ld_oys_customer
SET LastName = 'TutorialSurname',
  meta_source_file = 'manual_sql_demo'
WHERE CustomerID = '1001';

INSERT INTO dbo.ld_oys_transaction_ledger (
  TransactionID, AccountID, Amount, `Timestamp`,
  meta_batch_timestamp, meta_load_timestamp, meta_source_file
)
SELECT
  'DEMO_TX_1001_001', '2001', '12.34', '2026-11-09 12:00:00',
  CAST('2026-11-20 12:00:00' AS TIMESTAMP),
  CAST('2026-11-20 12:00:00' AS TIMESTAMP),
  'manual_sql_demo'
WHERE NOT EXISTS (
  SELECT 1
  FROM dbo.ld_oys_transaction_ledger
  WHERE TransactionID = 'DEMO_TX_1001_001'
);
```

`Timestamp` is backtick-quoted for Spark; the later Warehouse query uses
`[Timestamp]`. Business values, including `Amount`, remain strings in Landing.
The event date deliberately falls within the sample's reporting period,
showing that an unseen late event is accepted without a maximum-time watermark.
If the source has extra required/non-null fields beyond this documented
contract, extend the explicit insert columns and values before executing it.

#### Step 37a.4. Make the changes visible and run the gated Bronze load

**Goal:** let dbt observe the new source state and process both change types.

**Reason and need:** Spark commits can precede SQL endpoint visibility;
dbt must read the changed surname, new event, and aligned timestamps, not stale data.

**When and why used:** after mutation, refresh the Lakehouse SQL endpoint
metadata as described in O2/O4, or wait for synchronization and explicitly
verify it with read-only queries. Do not run the master to obtain the refresh:
its earlier loader would overwrite this exercise.

Rerun Step 37a.1's source queries through the Warehouse connection. Require
`TutorialSurname`, one Landing demo event but zero Bronze demo events, and
the selected demonstration time across all five source tables (use the
full-batch aggregate check from the complete loader section). Then execute
from the dbt project directory, stopping on each failure:

> **[OPTIONAL EXTENSION]**
```powershell
& ..\.venv\Scripts\dbt.exe source freshness --target dev --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw 'Freshness failed; stop before Bronze writes.' }
& ..\.venv\Scripts\dbt.exe test --select source:landing assert_landing_single_batch --target dev --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw 'Landing validation failed; stop before Bronze writes.' }
& ..\.venv\Scripts\dbt.exe test --select assert_transaction_events_immutable --target dev --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw 'Event conflict detected; stop before loading.' }
& ..\.venv\Scripts\dbt.exe snapshot --threads 1 --target dev --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw 'Snapshot failed; stop the demonstration.' }
& ..\.venv\Scripts\dbt.exe run --select b_oys_transaction_ledger --target dev --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw 'Ledger append failed.' }
& ..\.venv\Scripts\dbt.exe test --select path:snapshots/bronze path:models/010_Bronze path:tests/bronze --target dev --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw 'Bronze validation failed.' }
```

#### Step 37a.5. Inspect history, then prove the unchanged repeat is safe

**Goal:** observe the closed old customer version and exactly one appended event.

**Reason and need:** green commands alone do not prove historization or
once-only insertion; inspect validity boundaries, values, and count deltas.

**When and why used:** immediately after the gated load, run this read-only
T-SQL in the development Warehouse SQL editor and compare the recorded counts:

> **[OPTIONAL EXTENSION]**
```sql
select CustomerID, LastName, dbt_scd_id,
     dbt_valid_from, dbt_valid_to, dbt_is_deleted,
     meta_batch_timestamp, meta_source_file
from dev_bronze.b_oys_customer
where CustomerID = '1001'
order by dbt_valid_from;

select TransactionID, AccountID, Amount, [Timestamp],
     meta_batch_timestamp, meta_source_file
from dev_bronze.b_oys_transaction_ledger
where TransactionID = 'DEMO_TX_1001_001';
```

**Acceptance:** Customer's stored count increases by one. Its former current
row retains the old surname and closes at the demonstration time; the new
`TutorialSurname` row starts at that time and ends at `9999-12-31`, with
`dbt_is_deleted = 'False'`. Address, account, and card snapshot counts do not
change. The ledger count increases by exactly one, containing the demo ID
with account `2001` and amount `12.34`; all existing events remain unchanged.

Without rerunning the mutation cells, generator, or loader, repeat Step
37a.4's dbt commands and these inspections. All stored counts and customer
version IDs must remain unchanged: the check strategy sees no further surname
change, and the incremental model skips the already-loaded transaction ID.

**After the exercise:** preserve the demonstration history or deliberately
restore the customer through a strictly later observation. Never rewind a
snapshot timestamp or delete the Bronze event to recover the old totals.
A later baseline Landing overwrite followed by snapshots will record a
surname reversal; the appended event remains. If you rebuild Silver/Gold,
their amounts and the historical report acceptance figures will change.
The JSON comparison table and raw CSV/JSON files do not contain the manually
inserted event, so do not expect file-format reconciliation to pass until
you intentionally restore aligned inputs. Choose the generator-based path
below instead when a retained, replayable raw delivery is part of the lesson.

### Iteration 38. Demonstrate one real business change

**Goal:** verify controlled attribute changes and seven genuinely new events.

**Reason and need:** idempotence alone can also describe a loader that never
captures change; positive tests must demonstrate intended new history and events.

**When and why used:** after repeat-run checks, use an isolated later delivery
to prove exact snapshot/ledger deltas and another unchanged rerun.

Use this generator-based route when demonstrating file-to-history ingestion;
Iteration 37a above demonstrates the same Bronze mechanisms by editing the
source Delta tables directly. Run each route from its own understood baseline
and do not combine their expected count deltas.

This is a controlled **future verification exercise**, not a data change already
performed. The generator supports it through its `p_simulate_changes` parameter
cell (notebook default `1` = changes; use `0` for the baseline):

1. Run the generator with `p_simulate_changes = 1`. It creates a new complete
   delivery folder with a strictly later batch timestamp and, compared with the
   baseline, changes only:
   - customer `1001` (Eszter): `LastName` `Kovacs` -> `Nagy`;
   - the Permanent address of customers `1101` (`AddressID` 3193) and `1102`
     (`AddressID` 3194): new postal code, city, street, and house number.
   - three new transactions for customer `1001` (account `2001`) and four
     for customer `1002` (account `2002`), with deterministic new IDs.
   All baseline transactions and the other entity data remain unchanged.
   The transaction count and tier spending limits describe the baseline only;
   the extra transactions can increase the affected accounts beyond those limits.
2. Load that delivery and pass landing tests/freshness.
3. Snapshot and inspect the changed customer and addresses.
4. Run the incremental Bronze model and verify its ledger count increases by
   seven. Existing `TransactionID` values are skipped; repeating the same
   changed batch adds no more rows. Both CSV and JSON contain the extra events.

Inspect the deliberately changed customer in the Warehouse:

> **[OPTIONAL EXTENSION]**
```sql
select CustomerID, FirstName, LastName,
       dbt_valid_from, dbt_valid_to, dbt_is_deleted
from dev_bronze.b_oys_customer
where CustomerID = '1001'
order by dbt_valid_from;
```

Use the actual chosen key if it is not `1001`.

Inspect the moved addresses the same way:

> **[OPTIONAL EXTENSION]**
```sql
select AddressID, CustomerID, PostalCode, City, Street, HouseNumber,
       dbt_valid_from, dbt_valid_to, dbt_is_deleted
from dev_bronze.b_oys_customer_address
where AddressID in ('3193', '3194')
order by AddressID, dbt_valid_from;
```

**Expected:** one additional version for that customer (two versions if there
was only one before the test), and likewise for each of the two addresses. The
old version closes at the new batch observation time; the new version is
current. The other snapshots do not gain versions merely because their load
metadata changed.

Record the counts before and after: the customer snapshot increases by exactly
one, the address snapshot by exactly two, and other snapshot counts stay
unchanged. Run snapshots again without changing landing; no further versions
should appear. Running the generator again with `p_simulate_changes = 0`
reverts these values, which produces another version for the same three keys.
The Bronze ledger is append-only, so reverting to the baseline does not remove
the seven previously loaded transactions.

Do not mutate an already-snapshotted delivery and reuse its timestamp.
Because the generator is deterministic, rerunning it alone is not proof of
business-change history. Do not change the random seed just to manufacture one
change: that could alter many unrelated rows.

### Iteration 39. Demonstrate deletion and event conflict separately

**Goal:** verify tombstones, immutable-event rejection, and new-event insertion.

**Reason and need:** each behavior has different inputs and expected effects;
separate exercises identify which contract failed without mixing changes.

**When and why used:** after baseline and change checks, complete Bronze
acceptance in development before deriving or publishing downstream models.

**Snapshot deletion:** in another complete delivery, remove one customer, keeping
the table non-empty. After validation and snapshotting, inspect the closed row
and current `'True'` tombstone. Its deletion time follows dbt execution time.
Keep related test data consistent, or explicitly document intended orphans.

**Ledger conflict:** in controlled dev input, change the amount for an existing
transaction ID and run only:

> **[OPTIONAL EXTENSION]**
```powershell
..\.venv\Scripts\dbt.exe test --select assert_transaction_events_immutable --profiles-dir .
```

It should fail; do not proceed to the load. The stored Bronze event must remain
unchanged. Restore a valid later delivery before continuing.

**New ledger event:** in another complete controlled delivery, preserve existing
transactions and add one event with a genuinely new, unused `TransactionID`.
Record the ledger count. Run the loader and landing validation, then:

> **[OPTIONAL EXTENSION]**
```powershell
..\.venv\Scripts\dbt.exe test --select assert_transaction_events_immutable --profiles-dir .
..\.venv\Scripts\dbt.exe run --select b_oys_transaction_ledger --profiles-dir .
```

Stop if either command fails. The ledger count should increase by exactly one.
Repeat the test and model run against unchanged landing; the count must not
increase again. Finish with the full dbt test suite.

| Test scenario | Expected snapshot effect | Expected ledger effect |
|---|---|---|
| Same deterministic business data, new load metadata | No new versions | No new events |
| Same landing batch processed twice | No new versions | No new events |
| One changed customer surname | One additional customer version | No new events |
| One new transaction ID | No dimension versions if dimensions unchanged | One additional event, once |
| Changed amount for an existing transaction ID | Not applicable | Immutability test fails before load |

Use dev data only. Keep complete deliveries and process their timestamps in
order. Immediately regenerating the unchanged deterministic sample after a
deliberate edit would undo that edit in landing; snapshotting it could record
an unintended reversal. Restore test data intentionally through a later valid
delivery instead.

Never use `--full-refresh` or delete Bronze tables as a shortcut to make these
tests pass. No live data mutations or successful live results are implied by
these instructions.



> **DAY 5 — CORE SESSION:** build the minimum customer dimension and transaction fact. Expand the remaining dimensions and Gold models as additional work.

## Part X. Build the Silver Kimball star incrementally

> **Current code:** Silver reads Bronze and snapshots directly, without the
> historical staging layer, account SCD2 or a time dimension. Follow the
> [actual transaction lineage](#follow-one-transaction-through-the-models)
> and the [Silver models](../models/020_silver).

**Current implementation versus historical design:** the iterations in this
part retain earlier modelling ideas and examples for teaching. They are not a
description of the current dbt graph: there are no separate staging or
intermediate models. The implemented Silver models are in `models/020_silver`;
customer and card versions come from `ldh_oys_customer` and `ldh_oys_debitcard`,
the account is current-state, and the transaction fact reads Bronze directly.
Refer to those files and `models/core_schema.yml` for actual SQL and tests.
Historical snippets using staging aliases or hypothetical macros are not
drop-in code or evidence that those resources exist.

**Approved direction:** preserve the existing Bronze history and derive
business SCD2 dimension versions from it. Do not add a second snapshot layer
over current state or remove the Bronze snapshots.

The proposed star has one transaction fact row per `TransactionID`:

| Model | Intended grain and responsibility |
|---|---|
| s_dim_customer | One business version of a customer, including selected address attributes |
| s_dim_account | One business version of an account's descriptive attributes |
| s_dim_debitcard | One business version of a card |
| s_dim_date | One calendar date |
| s_dim_time | One second of the day, reusable across dates |
| s_fct_transaction | One immutable transaction event with applicable dimension keys |

These are planned models, not tables already created by this documentation.
Use separate date and time dimensions, retaining the complete transaction
timestamp on the fact. A combined date-by-second dimension would grow
unnecessarily large.

### Iteration 40. Configure the Silver model folder once

**Goal:** establish shared Silver schema and materialization defaults.

**Reason and need:** table and staging responsibilities should be
consistent before models are added; repeated model-level settings would drift.

**When and why used:** after Bronze acceptance, configure the folder used by
all typed staging, intermediate tables, dimensions, and facts developed next.

Under `models.dbt_oyster_demo_test_core` in the project configuration, configure
the existing Silver folder:

> **[REFERENCE ONLY]**
```yaml
    "020_silver":
      +schema: core_silver
      +materialized: table
```

**Why:** models under `models/020_silver` share the same schema configuration
and table materialization. No separate staging model folder is configured.

The target schema and dbt schema naming rules determine the final schema name.
The configuration alone creates neither a schema nor tables.

**Initial materialization decision:** rebuild derived Silver tables from retained
Bronze history rather than introducing another incremental state machine.
Version surrogate keys must be deterministic and stable across rebuilds.

**Check:**

> **[REFERENCE ONLY]**
```powershell
..\.venv\Scripts\dbt.exe parse --profiles-dir .
```

An unused Silver configuration warning is expected until the first Silver model
is added. It does not verify physical Warehouse creation or SQL execution.

### Next small iterations and modelling decisions

1. Add typed staging projections over all five Bronze entities as one shared
   pattern; preserve raw values needed to expose conversion errors.
2. Add conversion/key validation tests before dimension joins.
3. Decide customer address denormalization: the sample includes Permanent,
   Mailing, and Billing addresses. Select an explicit business rule, and reject
   ambiguous matches rather than taking an arbitrary address.
4. Derive customer version boundaries from both customer and selected-address
   history, then coalesce adjacent equal business states. Joining only current
   addresses would misrepresent historical customer versions.
5. Derive account and card dimensions with explicit SCD2 attributes. Balance is
   a time-varying measure, not a descriptive dimension attribute; decide its
   separate fact/grain rather than silently discarding it.
6. Add calendar and time-of-day dimensions, including explicit coverage and
   unknown-member policies.
7. Build the transaction fact with temporal dimension lookups and reconciliation
   checks ensuring joins do not multiply transactions or amounts.
8. Add shared dimension version tests, relationship tests, and controlled
   change/rebuild demonstrations.

**Open decisions before those implementations:**

- Transactions have `AccountID`, but no `CardID`. Do not infer the paying card
  by joining every card for an account; that can duplicate transaction measures.
  A card dimension needs a separate defensible analytical relationship or fact.
- Transaction event times can precede the earliest observed dimension version.
  Choose an explicit unknown-member or other approved inference policy; do not
  present observed history as known business history before observation began.
- Bronze version times represent observations. Temporal joins need documented
  half-open intervals (`valid_from <= time AND time < valid_to`), explicit delete
  handling, and non-overlap checks.
- Building Silver SCD2 from Bronze must preserve changes between Silver runs,
  not merely compare the latest current rows.

### Iteration 41. Consider typed staging for all five Bronze entities

**Goal:** rename, normalize, and type each Bronze entity without losing history.

**Reason and need:** temporal models need consistent inputs, while raw values
must remain available to explain failed casts or key normalization.

**When and why used:** after Silver configuration, add these reusable tables
before joins; the next iteration validates their conversion and history contracts.

**Historical design:** consider these five typed projections. The current
project does not materialize separate staging models: use the existing Bronze
models and the relevant Silver CTEs instead.

| Model | Typed/normalized business fields |
|---|---|
| Customer projection | customer_id, first_name, last_name |
| Customer address projection | address_id, customer_id, address_type, country, postal_code, city, street, house_number |
| Account projection | account_id, customer_id, balance |
| Debit card projection | card_id, account_id, card_tier, is_active |
| Transaction projection | transaction_id, account_id, amount, transaction_timestamp |

This is one iteration because all five apply the same staging responsibility:
rename, normalize, convert, and preserve lineage without joining or filtering.
These are conceptual responsibilities, not additional tables in this project.

#### Why staging tables instead of going directly to dimensions?

Persisted staging tables would separate two responsibilities:

1. **Staging:** clean and type individual Bronze entities while preserving their
   history and lineage.
2. **Dimensions and facts:** join entities, denormalize attributes, and construct
   business SCD2 versions and fact relationships.

> **[REFERENCE ONLY]**
```text
Bronze account history
  -> optional staging projection: trim IDs, convert Balance, preserve versions
    -> Silver dimension: determine descriptive SCD2 versions
```

**Benefits in this project:**

- Customer SCD2 combines customer and address history. Keeping conversion logic
  separate makes the temporal joins easier to understand and test.
- Conversion failures can be inspected before dimension construction.
- Cleaned account data can be reused by an account dimension and a balance fact
  without duplicating conversion expressions.
- Bronze remains unchanged and available for replay.

**Trade-off:** persisted staging tables add storage and rebuild time. They
capture the source state at build time, rather than automatically reflecting
later Bronze changes. Rebuild them in dependency order after Bronze updates
and before downstream models or tests; do not treat stale tables as current.

**Decision point:** Kimball and SCD2 do not require staging tables. These
reusable tables are one possible design, not a prerequisite for historization;
the current project does not create them.

**IDs remain text:** use `nullif(trim(CustomerID), '')`, not a numeric cast.
Leading zeros can be meaningful. Preserve the original value as
`customer_id_raw` (and equivalent raw columns for every key/reference).
Trimming can collapse distinct raw keys; validation is required before joins.

**Historical example: a transaction staging projection**

This example assumes the earlier landing and ledger columns; it is not the
current Bronze SQL. See `models/010_bronze/b_oys_transaction.sql` for that SQL.

> **[REFERENCE ONLY]**
```sql
select
    TransactionID as transaction_id_raw,
    nullif(trim(TransactionID), '') as transaction_id,
    AccountID as account_id_raw,
    nullif(trim(AccountID), '') as account_id,
    Amount as amount_raw,
    try_convert(decimal(18,2), nullif(trim(Amount), '')) as amount,
    [Timestamp] as transaction_timestamp_raw,
    try_convert(
        datetime2(6), nullif(trim([Timestamp]), ''), 120
    ) as transaction_timestamp,
    meta_batch_timestamp,
    meta_load_timestamp,
    meta_source_file
from {{ ref('b_oys_transaction_ledger') }}
```

Balance uses the same decimal conversion. Invalid conversions produce NULL,
not zero or another valid-looking fallback. Decimal conversion can round excess
fractional digits, so successful conversion alone is not a precision-quality
test. The original amount/balance strings remain available for diagnostics.

Transaction timestamps use the generator's format, with explicit style 120.
No timezone conversion is performed or inferred from this timezone-less field.
Date/time dimension design must establish the business timezone convention.

**Boolean conversion:** card activity maps case-normalized `true`/`1` to bit 1
and `false`/`0` to bit 0; all other values become NULL. The raw activity value is
retained. Do not equate an inactive card with a deleted card.

**History preservation:** the four snapshot-backed tables retain every row,
including tombstones, with:

> **[REFERENCE ONLY]**
```sql
dbt_scd_id as bronze_version_id,
dbt_valid_from as observed_valid_from,
dbt_valid_to as observed_valid_to,
dbt_is_deleted as source_deleted_raw,
case lower(trim(dbt_is_deleted))
    when 'true' then cast(1 as bit)
    when 'false' then cast(0 as bit)
    else cast(null as bit)
end as is_deleted
```

They also retain all three ingestion metadata fields. No `is_current` filter,
deduplication, or history coalescing is introduced here. Bronze version IDs are
lineage identifiers, not yet Silver dimension surrogate keys.

**Checks:**

> **[REFERENCE ONLY]**
```powershell
..\.venv\Scripts\dbt.exe parse --profiles-dir .
..\.venv\Scripts\dbt.exe ls --select path:models/020_silver --resource-type model --profiles-dir .
```

On an authenticated, approved network, after Bronze exists:

> **[REFERENCE ONLY]**
```powershell
..\.venv\Scripts\dbt.exe build --select +path:models/020_silver --indirect-selection cautious --profiles-dir .
```

**Expected:** the existing Silver models and selected upstream dependencies are
built and tested. Parsing alone does not prove valid conversions or data quality.

### Iteration 42. Validate staging before building dimensions

**Goal:** reject invalid conversions, required fields, and observation intervals.

**Reason and need:** successful table creation does not prove usable data;
overlapping histories or NULL converted keys can corrupt downstream joins.

**When and why used:** immediately after staging exists, run these gates
before constructing dimensions or facts from its normalized values.

These are historical proposed checks for typed projections. The current
implemented tests are defined in [core_schema.yml](../models/core_schema.yml)
and the project's `tests/` directory; the example checks below are not all
implemented.

| Model | Required normalized/converted columns (`not_null`) |
|---|---|
| Customer | customer_id |
| Address | address_id, customer_id, address_type |
| Account | account_id, customer_id, balance |
| Debit card | card_id, account_id, is_active |
| Transactions | transaction_id, account_id, amount, transaction_timestamp |

Example:

> **[REFERENCE ONLY]**
```yaml
      - name: amount
        description: Amount converted to decimal(18,2); failed conversion becomes NULL.
        data_tests: [not_null]
```

**Why:** blank normalized keys, unconvertible money/timestamps, and unrecognized
activity flags must produce visible test failures. We require these fields
for this exercise; descriptive fields such as surname and postal code do not
become mandatory without a business requirement.

For each snapshot-backed staging table, add `unique` and `not_null` on
`bronze_version_id`, plus `not_null` on `observed_valid_from`,
`observed_valid_to`, and `is_deleted`. Test normalized `transaction_id` for
uniqueness in the ledger staging table. Do not test historical dimension business keys
for uniqueness across versions.

Create [the shared interval test](../tests/silver/assert_staging_history_intervals.sql).
It combines all four histories and applies this window:

> **[REFERENCE ONLY]**
```sql
max(observed_valid_to) over (
    partition by entity_name, business_key
    order by observed_valid_from, bronze_version_id
    rows between unbounded preceding and 1 preceding
) as previous_max_end
```

Fail rows where:

> **[REFERENCE ONLY]**
```sql
observed_valid_from >= observed_valid_to
or observed_valid_from < previous_max_end
```

**Why:** reject zero/negative intervals and overlapping versions before temporal
joins can duplicate facts. Comparing against the maximum preceding end also
detects nested overlaps that a simple `lag` can miss. Adjacent intervals are
valid under half-open interval semantics. Tombstones participate in validation.

This catches overlapping histories collapsed onto the same trimmed key; it
does not prove that distinct raw keys with disjoint intervals identify the same
business entity. Missing timestamps are handled by the separate `not_null`
tests. Decimal rounding/scale checks and relationship rules remain future work.

To inspect the current Silver tests after its dependencies have been built:

> **[REFERENCE ONLY]**
```powershell
..\.venv\Scripts\dbt.exe ls --select +path:models/020_silver --resource-type test --indirect-selection cautious --profiles-dir .
```

Test discovery is not evidence that data checks passed live. Execute the
current build and tests in the intended environment and stop on failure.

### Iteration 43. Establish the address contract before denormalization

**Goal:** define supported address types and one occupied slot per customer/type.

**Reason and need:** joining ambiguous one-to-many addresses can multiply
customer states and transaction measures; missing types need an explicit policy.

**When and why used:** before customer timeline construction, test the
cardinality that makes three independent temporal address joins safe.

**Approved dimension layout:** include Permanent, Mailing, and Billing address
attributes as three separate column groups in `s_dim_customer`. An absent type
remains NULL; do not silently substitute another address type.

> **[REFERENCE ONLY]**
```text
customer_id, first_name, last_name
permanent_country, permanent_postal_code, permanent_city, ...
mailing_country, mailing_postal_code, mailing_city, ...
billing_country, billing_postal_code, billing_city, ...
```

**Why:** retain all available types while keeping one row per customer version.
A direct one-to-many address join could multiply transaction amounts.

Add a built-in `accepted_values` test to `address_type`:

> **[REFERENCE ONLY]**
```yaml
        data_tests:
          - not_null
          - accepted_values:
              arguments:
                values: ['Permanent', 'Mailing', 'Billing']
```

Staging trims but does not case-normalize address types; comparisons follow
Warehouse collation semantics. Unexpected labels must be investigated rather
than silently ignored during denormalization.

Create [the customer/address-type interval test](../tests/silver/assert_customer_address_type_intervals.sql).
For non-deleted address versions, calculate:

> **[REFERENCE ONLY]**
```sql
max(observed_valid_to) over (
    partition by customer_id, address_type
    order by observed_valid_from, bronze_version_id
    rows between unbounded preceding and 1 preceding
) as previous_max_end
```

Fail rows where `observed_valid_from < previous_max_end`.

**Why:** the existing interval test partitions by address ID. This additional
rule rejects two address IDs occupying the same customer's same address type
at the same instant, as well as overlapping versions of one address. Adjacent
intervals remain valid. Deleted-address tombstones do not occupy address slots.

This does not require every customer to have all three address types or prove
customer referential integrity. The separate interval/not-null tests still
validate basic history integrity and required fields.

> **[REFERENCE ONLY]**
```powershell
..\.venv\Scripts\dbt.exe ls --select +s_dim_customer --resource-type test --indirect-selection cautious --profiles-dir .
```

The command lists current customer-lineage tests; it does not implement the
historical interval checks above. The current customer snapshot selects the
highest address ID for each customer and address type; review that demo rule
against the source's business contract.

**Next dimension algorithm:** combine customer and address interval boundaries,
resolve the three address groups at each boundary, and coalesce adjacent equal
business states. Changes to any included address attribute can produce a
customer SCD2 version; load-metadata-only differences must not.

### Iteration 44. Construct the customer history timeline

**Goal:** derive candidate intervals from customer and address boundaries.

**Reason and need:** customer-only dates miss address changes; a shared
timeline makes each included attribute constant within a candidate interval.

**When and why used:** after staging/address gates pass, build and inspect
this table before introducing attribute joins or coalescing.

In this historical alternative, combine boundary dates from both histories.
The following illustrative SQL assumes typed `customer_observations` and
`address_observations` CTEs; these are not separate dbt models:

> **[REFERENCE ONLY]**
```sql
with boundaries as (
    select customer_id, observed_valid_from as boundary_at
    from customer_observations
    union
    select customer_id, observed_valid_to
    from customer_observations
    union
    select customer_id, observed_valid_from
    from address_observations
    union
    select customer_id, observed_valid_to
    from address_observations
),
intervals as (
    select
        customer_id,
        boundary_at as valid_from,
        lead(boundary_at) over (
            partition by customer_id order by boundary_at
        ) as valid_to
    from boundaries
)
select intervals.customer_id, intervals.valid_from, intervals.valid_to
from intervals
where intervals.valid_to is not null
  and exists (
      select 1
      from customer_observations as customer
      where customer.customer_id = intervals.customer_id
        and intervals.valid_from >= customer.observed_valid_from
        and intervals.valid_from < customer.observed_valid_to
  )
```

**Why:** customer-only version dates would miss an address addition, removal,
or attribute change. `union` deduplicates simultaneous boundaries; `lead`
constructs the candidate half-open periods. Address ends matter as much as starts.

The `exists` condition retains only intervals covered by an observed customer
version, including tombstones. An earlier address cannot invent earlier customer
history, and gaps in customer observation coverage remain gaps. Partitioning by
customer prevents one customer's changes from splitting another customer's history.

These are not final dimension rows. The next step resolves customer attributes
and Permanent/Mailing/Billing addresses for each candidate interval, followed by
coalescing adjacent periods with identical business state.

**Preconditions:** staging interval, required-field, and address ambiguity tests
must pass. The table constructs boundaries; it does not repair invalid histories
or choose between overlapping address versions.

> **[REFERENCE ONLY]**
```powershell
..\.venv\Scripts\dbt.exe ls --select +s_dim_customer --profiles-dir .
```

Inspect the existing customer lineage before a Fabric-connected build.
Acceptance cases include simultaneous customer/address changes, address removal,
customer coverage gaps, retained deletion periods, and separate customers.
Local fixture verification is not a substitute for live Fabric SQL validation.

### Iteration 45. Resolve customer attributes and all three address groups

**Goal:** attach one customer state and eligible addresses to each interval.

**Reason and need:** boundaries alone carry no business attributes; temporal
joins must retain missing address types without multiplying timeline rows.

**When and why used:** after timeline acceptance, reconcile joined states
before merging equal adjacent states into final dimension versions.

In the historical alternative, resolve one state per customer and interval.
The illustrative join below assumes an `address_observations` CTE and a
candidate timeline; neither is a separate model in the current project:

> **[REFERENCE ONLY]**
```sql
left join address_observations as permanent
    on permanent.customer_id = timeline.customer_id
   and permanent.address_type = 'Permanent'
   and permanent.is_deleted = 0
   and timeline.valid_from >= permanent.observed_valid_from
   and timeline.valid_from < permanent.observed_valid_to
```

Resolve customer names and `is_deleted` through an inner temporal join to
customer staging using the same start-inclusive/end-exclusive comparisons.
The timeline already includes every relevant boundary, so state is constant
within each candidate interval, provided the staging history tests pass.

Project these address fields for each prefix (`permanent_`, `mailing_`,
`billing_`): country, postal_code, city, street, and house_number.
For example:

> **[REFERENCE ONLY]**
```sql
permanent.country as permanent_country,
permanent.postal_code as permanent_postal_code,
permanent.city as permanent_city,
permanent.street as permanent_street,
permanent.house_number as permanent_house_number
```

**Why left joins:** a missing type or a deleted address produces NULL fields
without dropping its customer. Do not select an arbitrary matching row if
addresses overlap; run the address contract tests before this model.

**Approved deletion semantics:** preserve customer tombstones and the names
carried by Bronze. Resolve address histories independently, even during customer
deletion intervals. Do not invent address deletions from customer deletion.
Consumers must honor customer `is_deleted`.

Address IDs and ingestion metadata are not business attributes in this
projection. Replacing an address ID with identical address attributes does not
by itself need a new final customer business version. Candidate intervals can
still split there; later coalescing will remove redundant adjacent states.

Add [state uniqueness](../tests/silver/assert_customer_states_unique.sql) and
[timeline reconciliation](../tests/silver/assert_customer_states_reconcile.sql)
tests. The first rejects duplicate `(customer_id, valid_from)` rows. The second
combines expected and actual intervals and requires exactly one of each for
every `(customer_id, valid_from, valid_to)`, detecting lost, multiplied, extra,
or altered intervals.

> **[REFERENCE ONLY]**
```powershell
..\.venv\Scripts\dbt.exe build --select +s_dim_customer --indirect-selection cautious --profiles-dir .
```

Run after upstream tables are rebuilt and their validation tests pass. Local fixtures
cover missing types, address changes/removal, boundary equality, tombstones, and
the reconciliation failure cases; live Fabric execution remains a separate check.

**Next:** coalesce adjacent equal states and assign deterministic dimension
version keys. This intermediate table is not yet the final SCD2 dimension.

### Iteration 46. Materialize the customer business SCD2 dimension

**Goal:** coalesce equal touching states and assign stable customer version keys.

**Reason and need:** observation boundaries can create redundant periods;
business SCD2 must preserve real changes, reversals, gaps, and deletions.

**When and why used:** after state reconciliation passes, materialize and test
the dimension that later facts reference by deterministic surrogate key.

Create [s_dim_customer](../models/020_Silver/s_dim_customer.sql), inheriting Silver's
table materialization. It contains customer names, all three address groups,
`customer_id`, `customer_key`, `valid_from`, `valid_to`, `is_current`, and
`is_deleted`. No unknown member is introduced yet.

**First identify a business change:** use `lag` for each included attribute and
the preceding interval's end. These attributes are first/last name, customer
deletion state, and country/postal_code/city/street/house_number for Permanent,
Mailing, and Billing addresses. Compare previous and current attribute tuples
using NULL-aware `EXCEPT`. Start a new group unless the tuples match and
`previous_valid_to = valid_from`.

**Then merge each contiguous group:** a running sum of change markers assigns
the group; `min(valid_from)` and `max(valid_to)` produce the version range.
Take attributes from the group's first state. Never group globally by business
attributes: A -> B -> A must remain three separate versions. Identical states
on opposite sides of a coverage gap must also remain separate.

**Stable version key:**

> **[REFERENCE ONLY]**
```sql
convert(
    varchar(64),
    hashbytes(
        'SHA2_256',
        concat(
            len(versions.customer_id), ':', versions.customer_id, ':',
            convert(varchar(27), cast(versions.valid_from as datetime2(6)), 126)
        )
    ),
    2
) as customer_key
```

The length-prefixed normalized customer ID and explicit-format version start
form an unambiguous input. For unchanged input/history, rebuilding produces
the same key. This is a text hash surrogate, not an incrementing integer.
No external package is needed.

**Historical corrections:** inserting older observations or changing business
rules can alter version boundaries and therefore keys. Coordinate rebuilding
dependent facts; deterministic keys do not make arbitrary backfills harmless.

**Current versus active:** `is_current` is bit 1 only when the end is the
configured `9999-12-31` sentinel. A current tombstone is both current and deleted.
Do not confuse “latest observed row” with “currently active customer.”

Add seven generic tests in
[the dimension YAML](../models/020_Silver/_silver__dimensions.yml): unique/non-null
version key and non-null customer ID, boundaries, and flags. Add
[interval validation](../tests/silver/assert_dim_customer_intervals.sql) and
[current-key uniqueness](../tests/silver/assert_dim_customer_current_unique.sql)
as two singular tests. Nullability tests complement, not replace, temporal tests.

**Testing note:** if composite uniqueness checks become common, move the repeated
pattern into a generic test, using `dbt-utils` or a project-owned test, to reduce
duplication. Keep singular SQL tests for checks that need model-specific filters
or additional logic.

Run all upstream history/address/state validations first. After their tables
exist and tests pass, execute:

> **[REFERENCE ONLY]**
```powershell
..\.venv\Scripts\dbt.exe run --select s_dim_customer --profiles-dir .
..\.venv\Scripts\dbt.exe test --select s_dim_customer --profiles-dir .
```

**Expected:** nine customer dimension tests pass. Local fixture checks cover
adjacent equality (including NULL), attribute changes, A -> B -> A, gaps,
address changes, deletion transitions, and empty input. Native Fabric hashing,
table creation, and live data tests still require a Fabric-connected run.

### Iteration 47. Apply business SCD2 to accounts and debit cards

**Goal:** derive account and card versions using their descriptive attributes.

**Reason and need:** balance-only observations must not create account
dimension versions; two matching algorithms now justify a shared macro.

**When and why used:** after proving customer coalescing, reuse the pattern
for ownership and card history required by later transaction and tier facts.

Create [s_dim_account](../models/020_Silver/s_dim_account.sql) and
[s_dim_debitcard](../models/020_Silver/s_dim_debitcard.sql). These are rebuilt Silver
tables derived from complete Bronze observation histories, not new snapshots.

| Model | Business key | Attributes defining versions |
|---|---|---|
| s_dim_account | account_id | customer_id, is_deleted |
| s_dim_debitcard | card_id | account_id, card_tier, is_active, is_deleted |

**Why exclude balance:** money is a measure rather than an account description.
A balance-only change in Bronze must not create another account dimension
version. Preserve balance history in staging until its fact grain is decided.
An ownership change, by contrast, creates a new account version.

Both use [coalesce_observed_dimension](../macros/coalesce_observed_dimension.sql),
a shared macro applying the established customer coalescing algorithm directly
to staging observation intervals:

> **[REFERENCE ONLY]**
```sql
{{ coalesce_observed_dimension(
    relation=ref('b_oys_account_history'),
    business_key='account_id',
    version_key='account_key',
    attributes=['customer_id', 'is_deleted']
) }}
```

> **[REFERENCE ONLY]**
```sql
{{ coalesce_observed_dimension(
    relation=ref('b_oys_debit_card_history'),
    business_key='card_id',
    version_key='debitcard_key',
    attributes=['account_id', 'card_tier', 'is_active', 'is_deleted']
) }}
```

**Why a shared macro now:** two models require the exact same algorithm with
different keys/attributes. Reuse that algorithm rather than copying it twice.
The existing customer model is unchanged because it already consumes its
denormalized customer-state timeline.

The macro projects only the selected descriptive attributes, compares adjacent
tuples with NULL-aware `EXCEPT`, and coalesces only touching equal intervals.
It preserves A -> B -> A and coverage gaps. Version keys use the same SHA-256,
length-prefixed business key plus explicit-format version start as customer.
Keys are stable for unchanged history; historical corrections require
coordinated downstream rebuilds.

**Relationships:** customer/account IDs in these tables are source business
references, not dimension surrogate foreign keys. Do not copy customer names
into account/card or join dimensions to other dimensions at this step. Future
facts resolve dimension keys directly. In particular, transaction data lacks
CardID, so these dimensions do not invent a card-to-transaction relationship.

**Deletion and activity:** tombstones remain included; `is_current` denotes an
open-ended version, not an active entity. Card `is_active` and `is_deleted`
remain independent flags.

Add eight generic tests for account and nine for debit card in
[dimension YAML](../models/020_Silver/_silver__dimensions.yml). Required fields
include their business references; card tier remains nullable because no
mandatory-tier business rule has been agreed.
Add shared [interval validation](../tests/silver/assert_account_card_dimension_intervals.sql)
and [current-version uniqueness](../tests/silver/assert_account_card_current_unique.sql)
tests, partitioning by entity and normalized business key.

After staging validation passes and its tables exist:

> **[REFERENCE ONLY]**
```powershell
..\.venv\Scripts\dbt.exe run --select s_dim_account s_dim_debitcard --profiles-dir .
..\.venv\Scripts\dbt.exe test --select s_dim_account s_dim_debitcard --profiles-dir .
```

**Expected:** 19 new dimension tests pass. Locally check balance-only changes,
ownership changes, tier/activity/account changes, deletion transitions, gaps,
NULL attributes, repeat rebuilds, and coalescing. Native Fabric hashing and
live table creation still require the authenticated Fabric-connected run.

### Iteration 48. Add date and time-of-day reference dimensions

**Goal:** create complete day-grain and second-grain reference tables.

**Reason and need:** facts need stable calendar/clock keys, including periods
with no activity; a combined date-by-second table would grow unnecessarily.

**When and why used:** before fact lookups, validate configured date coverage
and the 86400-second clock so missing keys cannot silently drop transactions.

Create [s_dim_date](../models/020_Silver/s_dim_date.sql) and
[s_dim_time](../models/020_Silver/s_dim_time.sql) as Silver tables.
These are static reference dimensions, not SCD2 histories.

| Model | Grain | Key |
|---|---|---|
| s_dim_date | One calendar day | Integer YYYYMMDD |
| s_dim_time | One second of the day | Integer seconds since midnight, 0-86399 |

Add these project variables:

> **[REFERENCE ONLY]**
```yaml
vars:
  silver_date_start: '2020-01-01'
  silver_date_end: '2035-12-31'
```

Both bounds are inclusive. This default produces 5844 calendar rows; the time
dimension always contains 86400 rows. Calendar generation is independent of
transaction activity, so dates with no activity and future dates remain available.

The [calendar bounds macro](../macros/silver_calendar_bounds.sql) validates
the ISO date strings, ascending bounds, and a maximum of 100000 inclusive days.
The SQL generators cross join five ten-row digit sets to produce integers
0-99999; invalid/oversized ranges fail compilation rather than truncate silently.

Date attributes are calendar year, quarter, month, day, ISO weekday, and weekend
flag. Weekdays use days elapsed since Monday 1900-01-01, with modulo normalized
for earlier dates, rather than session-dependent DATEFIRST or language settings.
No holiday or fiscal-calendar rules are invented.

> **[REFERENCE ONLY]**
```sql
((datediff(day, cast('19000101' as date), calendar_date) % 7 + 7) % 7) + 1
    as iso_weekday
```

Time attributes are hour, minute, and second. For example, 14:35:12 has key
52512 (14*3600 + 35*60 + 12). The future fact retains its full timestamp,
including fractional seconds; the time dimension groups it at second precision.
Do not treat the date/time split as a timezone conversion. The source timezone
convention remains an explicit decision before fact modelling.

Add unique/non-null tests for date/time keys and values, and non-null tests on
every attribute. Add [calendar validation](../tests/silver/assert_dim_date_calendar.sql)
and [clock validation](../tests/silver/assert_dim_time_clock.sql) to check complete
coverage, extrema, and key/attribute consistency. The calendar count, distinct
date count, and inclusive extrema together enforce contiguous daily coverage.

> **[REFERENCE ONLY]**
```powershell
..\.venv\Scripts\dbt.exe run --select s_dim_date s_dim_time --profiles-dir .
..\.venv\Scripts\dbt.exe test --select s_dim_date s_dim_time --profiles-dir .
```

**Expected:** 19 tests pass. Unknown members and fact lookups are not introduced
by this step. Out-of-calendar transaction handling must be validated explicitly
before the fact is published; do not silently discard unmatched dates.

### Iteration 49. Make missing historical coverage explicit

**Goal:** define unmatched lookup behavior and add customer/account Unknown rows.

**Reason and need:** pre-observation events lack proven ownership or attributes;
explicit Unknown members preserve their measures without inventing history.

**When and why used:** before implementing the fact, test this strict policy.
Iteration 56 later adds an explicit, flagged initial-history inference option;
do not confuse that later assumption with the strict baseline developed here.

**Problem:** generated transactions can predate our first source extraction.
Dimension intervals begin when attributes were observed, not necessarily when
they became true in the business. Assigning the first known version to every
earlier transaction would invent historical ownership and address knowledge.

**Chosen policy:** strict event-time lookups with explicit Unknown members,
not first-known historical inference.

| Lookup situation | Planned fact treatment |
|---|---|
| Exactly one non-deleted version covers transaction time | Use its dimension version key |
| No matching observed version | Use Unknown and expose lookup status |
| Multiple matching versions | Fail validation, never select an arbitrary match |
| Date outside calendar bounds | Fail coverage validation; extend the calendar |
| No CardID in the transaction | Do not invent a debit-card relationship |

Customer lookup must first resolve account ownership at transaction time, then
the owner's customer version at the same time. Without historical account
ownership, historical customer attribution is also unknown.

**Alternative considered:** first-known inference assigns the earliest observed
version to earlier events and explicitly flags it as inferred. This improves
attribution but assumes the earlier ownership/attributes were the same. We do
not make that assumption. Initial reports can therefore legitimately contain
many Unknown transactions. Their amounts must still be retained and reconciled.

**Implemented in this iteration:** add one synthetic row to each of
[s_dim_customer](../models/020_Silver/s_dim_customer.sql) and
[s_dim_account](../models/020_Silver/s_dim_account.sql):

| Attribute | Unknown customer | Unknown account |
|---|---|---|
| Surrogate key | UNKNOWN_CUSTOMER | UNKNOWN_ACCOUNT |
| Business IDs and descriptive attributes | NULL | NULL |
| is_unknown | 1 | 1 |
| is_deleted | NULL (unknown, not assumed active) | NULL |
| valid_from | 0001-01-01 | 0001-01-01 |
| valid_to | 9999-12-31 | 9999-12-31 |
| is_current | 1 | 1 |

All observed rows have `is_unknown = 0`. Reserved surrogate keys cannot collide
with the hexadecimal SHA-256 version keys. No source business ID is invented.
The synthetic date range is a technical convention, **not historical evidence**.
Future temporal joins must exclude `is_unknown = 1`, then explicitly use the
reserved key when no observed version matches.

The shared account/card coalescing macro accepts an optional `unknown_key`:

> **[REFERENCE ONLY]**
```sql
{{ coalesce_observed_dimension(
    relation=ref('b_oys_account_history'),
    business_key='account_id',
    version_key='account_key',
    attributes=['customer_id', 'is_deleted'],
    unknown_key='UNKNOWN_ACCOUNT'
) }}
```

Card behaviour remains unchanged. It has no transaction lookup requirement
because the event source supplies no CardID.

**Adapt tests without weakening observed-data rules:** business ID and deletion
flag `not_null` tests apply only to observed rows:

> **[REFERENCE ONLY]**
```yaml
        data_tests:
          - not_null:
              config:
                where: "is_unknown = 0"
```

Surrogate-key uniqueness/non-null, boundary non-null, and current-flag non-null
tests still cover all rows. Historical overlap/current-key tests exclude the
synthetic members. Add non-null `is_unknown` tests and
[the Unknown-member contract test](../tests/silver/assert_dimension_unknown_members.sql):
exactly one Unknown per dimension, correct reserved keys, NULL business IDs and
deletion status, expected technical boundaries, and no observed reserved-key use.

After rebuilding customer/account (and with existing card available):

> **[REFERENCE ONLY]**
```powershell
..\.venv\Scripts\dbt.exe run --select s_dim_customer s_dim_account --profiles-dir .
..\.venv\Scripts\dbt.exe test --select s_dim_customer s_dim_account --profiles-dir .
```

**Acceptance:** one additional synthetic row per affected dimension; existing
observed version keys/attributes remain unchanged. Even an empty observed
history produces its Unknown member. Native Fabric execution remains a live
verification step.

**Local verification completed:** `dbt parse` passed with only the existing
unused example-model configuration warning. Rendered SQL fixtures in SQLite
(with replacements for native T-SQL hash/date primitives) verified empty and
populated histories, observed-only test filters, and rejection of missing or
duplicate Unknown members, invented IDs, assumed deletion status, invalid
reserved keys/bounds, NULL flags, and observed reserved-key use. These are local
logic checks, not successful live Warehouse data tests.

**Next step, not implemented yet:** the transaction fact will preserve event
ID, source account ID, full timestamp, amount, and lookup statuses. Left temporal
lookups must retain unmatched transactions, reject ambiguous matches, and
reconcile event counts/amounts. Adding Unknown rows alone does not implement any
of those lookups or error gates.

### Iteration 50. Build the transaction star fact

**Goal:** retain one immutable event with account, customer, date, and time keys.

**Reason and need:** event-time attribution requires temporal ownership and
customer lookups; unmatched or ambiguous joins must not lose or inflate measures.

**When and why used:** after dimension and Unknown contracts pass, build the
fact and validate grain, lineage, amounts, relationships, and temporal mapping.

**Grain:** one immutable source `TransactionID` per row. The ID is a degenerate
dimension; there is no need to invent another transaction surrogate key.
[s_fct_transaction](../models/020_Silver/s_fct_transaction.sql) inherits Silver's
`table` materialization, not incremental append. Bronze retains immutable events;
Silver rebuilds their dimensional attribution when new history becomes available.
This avoids permanently freezing an early Unknown assignment.

**Star relationships:** the fact references account, customer, date, and time
dimensions directly. Account/customer business IDs retained in the fact are
lineage, not additional dimension-to-dimension relationships. No `CardID` exists
in the event source; no card attribution is inferred.

**Business-effective limitation:** event-time lookup uses observation intervals,
not proven business-effective dates. We neither extend the first known version
backwards nor select current ownership for old transactions. Timestamps remain
as supplied; establish a source timezone contract before mixing differently
zoned event feeds.

The account lookup retains every transaction through a left join:

> **[REFERENCE ONLY]**
```sql
with account_lookup as (
    select
        transactions.*,
        accounts.account_key,
        accounts.customer_id
    from transaction_observations as transactions
    left join {{ ref('s_dim_account') }} as accounts
        on accounts.account_id = transactions.account_id
       and accounts.is_unknown = 0
       and accounts.is_deleted = 0
       and transactions.transaction_timestamp >= accounts.valid_from
       and transactions.transaction_timestamp < accounts.valid_to
)
```

The customer join uses that historical owner's business ID and the same
half-open `[valid_from, valid_to)` comparison. Unknown synthetic members are
excluded from both temporal joins. A missing match maps explicitly to
`UNKNOWN_ACCOUNT` / `UNKNOWN_CUSTOMER`; deletion versions are not eligible.
`no_account_history` therefore means no eligible non-deleted coverage, including
pre-observation events, gaps, deleted periods, or absent IDs. It does not claim
which of those causes occurred.

| Account status | Customer status | Meaning |
|---|---|---|
| matched | matched | Both observed event-time versions resolved |
| matched | no_customer_history | Owner is known, but eligible customer coverage is not |
| no_account_history | account_unresolved | No historical owner can be inferred |

**Do not hide ambiguity:** no `top 1`, `row_number` deduplication, or arbitrary
version selection is used. Overlapping matches can multiply rows; upstream
interval tests, fact `unique(transaction_id)`, and reconciliation must fail
before publication. A successful `dbt run` alone is not acceptance.

**Date/time:** left join calendar date and integer seconds since midnight.
Do not cast the timestamp to `time(0)`: fractional seconds may round to the next
second/day. Instead use:

> **[REFERENCE ONLY]**
```sql
datepart(hour, transaction_timestamp)*3600
+ datepart(minute, transaction_timestamp)*60
+ datepart(second, transaction_timestamp)
```

The full `datetime2(6)` timestamp remains in the fact. Missing calendar coverage
leaves a NULL key and fails required-key validation rather than dropping the
event. Extend configured date bounds and rebuild the calendar/fact.

**Measures and lineage:** retain the signed decimal amount without inventing
currency or balance semantics. Retain normalized/raw transaction and account
IDs plus original batch/load/file metadata; do not replace them with rebuild
timestamps. Balance remains a separate future grain decision.

**Tests added** in [fact metadata](../models/020_Silver/_silver__facts.yml) and
[Silver tests](../tests/silver): 20 tests (17 generic and three singular).

- Unique/non-null transaction IDs, required source fields and dimension keys.
- Four dimension relationship checks and accepted, non-null lookup statuses.
- [Reconciliation](../tests/silver/assert_transaction_reconciliation.sql):
  bidirectional null-aware row comparison of event values/lineage, row counts,
  and signed total amounts using decimal(38,2) aggregation.
- [Temporal attribution](../tests/silver/assert_transaction_temporal_lookups.sql):
  resolved versions must match source ID, observed ownership, interval, and
  non-deleted state; Unknown cannot hide an eligible observed match; statuses
  must agree with the resulting keys.
- [Calendar mapping](../tests/silver/assert_transaction_calendar_keys.sql):
  keys must correspond to the retained event timestamp.

Unknown is valid, not an automatic test failure. Monitor its volume and amount:

> **[REFERENCE ONLY]**
```sql
select
    account_lookup_status,
    customer_lookup_status,
    count_big(*) as transaction_count,
    sum(cast(amount as decimal(38,2))) as signed_amount
from dev_silver.s_fct_transaction
group by account_lookup_status, customer_lookup_status;
```

Use the target's actual schema (`dev_silver` for development, `silver` for
production). No arbitrary Unknown-rate threshold has been invented.

**Build/acceptance sequence** (requires reachable authenticated Fabric):

> **[REFERENCE ONLY]**
```powershell
..\.venv\Scripts\dbt.exe build --select +s_fct_transaction --profiles-dir .
..\.venv\Scripts\dbt.exe test --select path:tests/silver --profiles-dir .
```

The first command includes upstream models/snapshots and their relevant tests;
it can update Bronze snapshots, so run it only against the intended source
batch/target. The second assumes all Silver models, including the independent
card dimension, already exist. Sources are not loaded by dbt.
Do not publish to reporting until tests pass. Tests are detection gates, not an
atomic deployment: an ordinary table rebuild can be visible before subsequent
tests fail. Isolated build schemas and controlled promotion remain future work.

**Local verification completed:** `dbt parse` passed with only the preserved
unused example configuration warning. Manifest checks confirmed the table
materialization, 20 attached fact tests, and all four relationships.
Rendered SQL fixtures in SQLite, substituting T-SQL date/count primitives,
verified 12 event-time scenarios: pre-observation events, exact boundaries,
owner/address changes, customer coverage starting later, gaps, deleted states,
absent accounts, and fractional seconds without rounding. Negative mutations
detected wrong historical versions/owners/statuses, hidden eligible matches,
missing/duplicated events, changed amounts/lineage, incorrect calendar keys,
and broken relationships. Separate fixtures detected overlapping account or
customer matches and missing date/time coverage; late history resolved an
Unknown assignment after rebuild, and an empty ledger stayed empty.
These checks do not substitute for native Fabric execution or verify native
decimal arithmetic/adapter deployment.

### Iteration 51. Make Silver acceptance repeatable

**Goal:** name the upstream read-only gate and complete Silver build selection.

**Reason and need:** an ancestor selection can write Bronze and omit independent
models; acceptance must explicitly include every Silver dependency and test.

**When and why used:** once the Silver star exists, preview selectors and
reuse these commands for development checks and the later orchestration runner.

**Reason:** `+s_fct_transaction` selects its ancestors, including mutable Bronze
resources, but does not include the independent card dimension. A Silver-only
acceptance run should be explicit about what it reads and writes.

Add [named selectors](../selectors.yml):

- `silver_upstream_checks`: generic and singular tests for existing Landing and
  Bronze relations, including snapshot and source column tests. It selects only
  tests, not the models/snapshots themselves.
- `silver`: every model under `models/020_silver` plus every shared singular test
  under `tests/silver`. Generic model tests are included by dbt's normal indirect
  selection. Includes card, calendar, staging, intermediate models, dimensions,
  and transaction fact.

Neither selector runs the loader or updates Bronze. Existing Landing/Bronze
relations must already exist, and their data must represent the intended
processed batch. A skipped source delivery is not repaired by rebuilding Silver.
Do not run concurrent loaders/snapshots during acceptance: the models read
their inputs at different times, and these commands do not pin a cross-table
source version.

**Preview before writes**, from the dbt project directory:

> **[REFERENCE ONLY]**
```powershell
& ..\.venv\Scripts\dbt.exe parse --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw 'Project parsing failed.' }
& ..\.venv\Scripts\dbt.exe ls --selector silver_upstream_checks --output name --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw 'Upstream selection failed.' }
& ..\.venv\Scripts\dbt.exe ls --selector silver --output name --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw 'Silver selection failed.' }
```

`parse` and `ls` verify project structure/selection, not table existence, SQL
execution, or data quality. The upstream list must contain only tests. The
Silver list must contain only Silver models and their tests, with no executable
snapshots or Bronze models. Recheck the list after adding new resources.

**Execute acceptance, stopping on failure:**

> **[REFERENCE ONLY]**
```powershell
& ..\.venv\Scripts\dbt.exe test --selector silver_upstream_checks --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw 'Upstream validation failed; stop before rebuilding Silver.' }
& ..\.venv\Scripts\dbt.exe build --selector silver --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw 'Silver build or validation failed; do not publish.' }
```

`dbt build` orders models and tests by dependency. Do not replace it with an
unchecked `run` followed much later by `test`. Skipped downstream nodes after an
upstream failure are not successful acceptance. Inspect the console and
`target/run_results.json` immediately after each command; the next command can
overwrite that artifact. Source freshness is separate from these data tests;
when required, run the existing freshness checks against the delivery SLA.

**Acceptance checklist:**

| Area | Required result |
|---|---|
| Upstream | All selected tests pass; no key, immutability, or batch violations |
| History | Positive-length, non-overlapping observed intervals; adjacency allowed |
| Customer | No simultaneous ambiguous address type; state reconciliation passes |
| SCD2 | Stable observed keys for unchanged input; no duplicate current versions |
| Unknown | Exactly one customer/account Unknown member, correct reserved-key contract |
| Calendar | Configured inclusive date coverage; 86400 second-grain time rows |
| Fact | One row per source transaction; source values, count, signed total preserved |
| Relationships | All four fact keys resolve; no missing date/time coverage |
| Temporal mapping | Event-time versions/ownership/statuses agree; no arbitrary overlap resolution |
| Reporting | Review Unknown counts/amounts explicitly; no invented zero-Unknown requirement |

**Understanding the shared interval test:**
[assert_staging_history_intervals](../tests/silver/assert_staging_history_intervals.sql)
uses the maximum end of *all* earlier intervals for each entity/business key,
not only `lag(valid_to)`. This detects nested overlap:
`[1,10)`, `[2,3)`, `[4,5)`; the third interval still overlaps the first.
`[1,2)` followed by `[2,3)` is valid adjacency. `from >= to` is invalid.
NULL bounds are rejected by separate required-field tests.
The test includes deletion versions because tombstones also occupy observed
history; business eligibility is a separate fact-lookup rule.
It does not reject gaps or infer coverage before first observation. Unknown
members and temporal fact tests address unmatched event times.

**Controlled history scenarios** (development only, retain raw test deliveries):

1. Rebuild Silver with unchanged Bronze: observed dimension keys and fact
   assignments/counts/amounts must remain unchanged.
2. Process an approved attribute-change batch through the loader and Bronze
   snapshots, then repeat acceptance. Check the relevant SCD2 boundary;
   unchanged business states must not gain unnecessary Silver versions.
3. Use events at an observed version start and end: start is inclusive, end
   exclusive. Ownership lookup must use the version at the event time.
4. Check pre-observation/gap/deleted-period events: retain each event and amount,
   use Unknown where no eligible history exists, expose lookup status.
5. Replay a fixture with eligible history arriving later: rebuild Silver;
   attribution can change from Unknown to matched, never the source amount.
6. In isolated fixtures only, introduce an overlap or out-of-calendar event:
   acceptance must fail, not silently choose a version or drop the transaction.

Do not edit production history merely to demonstrate a failure. Fixtures must
use controlled observation boundaries; replaying an old extraction alone does
not guarantee historically accurate snapshot effective times, especially for
hard deletes. None of these live scenarios has been claimed as executed here.

**Local verification completed:** `dbt parse` passed with only the preserved
unused example configuration warning. Actual `dbt ls --selector ... --output
json` output was compared with manifest resource paths, not just row counts:
`silver_upstream_checks` selects exactly 27 tests; `silver` selects exactly
13 models and 110 tests. The selectors are disjoint and together cover all
137 current data tests, including shared singular tests. Neither selects
executable Bronze models or snapshots. These are selection checks, not live
Warehouse builds or passing data-test results.

**Publication boundary:** successful validation is necessary but does not hide
in-progress table rebuilds from readers. Coordinate a maintenance window or
implement isolated build schemas and promotion separately before treating this
as a production release process.

**Current implementation boundary:** iterations 40-51 are implemented.
Five dimensions, explicit customer/account Unknown members, and the transaction
star fact with validation tests and repeatable acceptance selectors are present.
Live Warehouse execution and controlled publication remain external verification steps.

### Iteration 52. Attempt live development acceptance and stop at the input gate

**Goal:** run the upstream gate and classify failures before further writes.

**Reason and need:** local parse/fixture success cannot prove remote table
availability; missing relations and data violations require different remedies.

**When and why used:** at the first live acceptance attempt, inspect the
recorded failure below as a troubleshooting exercise, not a required failure
to reproduce. A fresh complete build should pass and skip irrelevant repairs.

The user approved live validation against the configured development target.
Run the upstream gate explicitly against `dev`:

> **[REFERENCE ONLY]**
```powershell
& ..\.venv\Scripts\dbt.exe test --selector silver_upstream_checks --target dev --profiles-dir .
if ($LASTEXITCODE -ne 0) { throw 'Upstream validation failed; do not rebuild Silver.' }
```

**Observed result:** connection succeeded; 27 tests executed, eight passed and
19 errored. These are execution errors, not 19 demonstrated data-quality
violations.

| Result | Live evidence |
|---|---|
| Eight passes | Unique/non-null business IDs for Landing customer, account, debit card, and transaction ledger |
| 16 errors | The five expected `dw_oyster_path.dev_bronze.b_oys_*` relations could not be resolved |
| Two errors | `lh_oyster_path.dbo.ld_oys_customeraddress` could not be resolved |
| One error | The mixed-batch test could not resolve `meta_batch_timestamp` |

The metadata error establishes that the expected column is unavailable in at
least one referenced Landing relation; it does not identify all affected
tables. An invalid-object error does not prove that equivalent data is absent
from every other schema or target.

**Safety decision:** do not run the Silver build, loader, snapshots, or Bronze
ledger append after this failed gate. No production target was selected and no
Silver model was rebuilt by this attempt. Do not remove tests, substitute load
time for extract time, or point development at production merely to turn the
gate green.

**Follow-up status at that time:** a read-only inspection confirmed four
Landing tables and no `meta_batch_timestamp`; the Warehouse had only the
transaction ledger and date/time dimensions among the relations expected by
Silver. The active-card cardinality assumption was supported by the data: all
102 accounts had exactly one active card. The transaction ledger contained
4,840 distinct transactions spanning 2026-10-09 through 2026-11-09, with no
NULL transaction IDs, account IDs, amounts, or timestamps. These Landing
findings were addressed in iteration 54 below.

### Iteration 53. Create local Gold consumer models

> **Current code:** the consumer fact is
> [g_fct_periodic_spend_snapshot](../models/030_gold/g_fct_periodic_spend_snapshot.sql),
> using a 30-day account spend window and the demo tier thresholds documented
> in [Silver and Gold](#5-silver-and-gold).

**Goal:** prepare a stable Gold projection of the Silver star schema and add
the account/day dataset needed by the exercise's tier-alignment report.

**Reason and need:** Silver owns conformed history and event-time attribution. Gold should
provide an explicit, consumer-facing projection rather than duplicate or
redefine that logic. The daily account snapshot is a different fact from the
transaction ledger: each row represents one account at the end of one
snapshot date.

**When and why used:** after Silver modeling and selector checks, develop Gold
locally in the small substeps below. Execute it only after the upstream live
gate passes; reporting consumes its tested, explicit column contract.

#### Step 53a. Configure Gold without adding a model yet

**Goal:** establish the Gold schema, table default, thresholds, and end date.

**Reason and need:** consumer policy must be explicit before implementing
classification; configuration alone must not be mistaken for published data.

**When and why used:** first in Gold development, parse the settings before
adding projections that will inherit them.

Configure Gold tables in [dbt_project.yml](../dbt_project.yml):

> **[REFERENCE ONLY]**
```yaml
vars:
  gold_tier_gold_threshold: 2000
  gold_tier_platinum_threshold: 5000
  gold_snapshot_end_date: '2026-11-09'

models:
  dbt_oyster_path:
    030_Gold:
      +schema: gold
      +materialized: table
```

The thresholds are configurable starting values from the exercise SQL, not
approved business policy. Platinum must be greater than Gold; dbt compilation
rejects invalid threshold ordering.

The daily snapshot end date is an explicit reporting parameter, defaulting to
`2026-11-09`, the latest date used by the generated example data. The model
does not use the current date. It keeps daily account snapshots from the first
transaction date through the configured end date, bounded by the latest
transaction date in the fact. This preserves daily history while keeping the
exercise's as-of date stable when the project is run later.

#### Step 53b. Add the dimension and transaction projections

**Goal:** expose the existing Silver star through explicit Gold column lists.

**Reason and need:** Gold should stabilize consumer naming and fields, not
duplicate historical attribution or silently inherit future upstream columns.

**When and why used:** after configuration parses, add and inspect the six
projections before introducing the new account/day fact.

Create explicit `ref()` projections for the customer, account, debit-card,
date, and time dimensions, plus the transaction fact:

| Gold model | Grain/purpose |
|---|---|
| `g_dim_customer` | Silver customer SCD2 versions for consumption |
| `g_dim_account` | Silver account SCD2 versions for consumption |
| `g_dim_debitcard` | Silver debit-card SCD2 versions for consumption |
| `g_dim_date`, `g_dim_time` | Shared reporting calendar and clock |
| `g_fct_transaction` | One row per source transaction |
| `g_fct_account_tier_daily_snapshot` | One row per active account and snapshot date |

Explicit column lists are intentional: they stabilize the reporting contract
and prevent an upstream schema addition from silently changing the Gold
interface. The transaction fact retains the Silver event-time keys. It does
not invent a card key, because the transaction source contains no card ID.

#### Step 53c. Add the account/day tier snapshot

**Goal:** derive daily account state and its rolling 30-day spend classification.

**Reason and need:** periodic tier comparison has a different grain from
events; it requires end-of-day versions and an explicit rolling window.

**When and why used:** after the Gold projections exist locally, add this
fact for the tier-alignment report without changing transaction-grain measures.

The account/day snapshot uses the account, customer, and active-card SCD2
versions valid at the end of the snapshot day. Intervals remain half-open,
`[valid_from, valid_to)`. Rolling spend includes the snapshot date and the
previous 29 calendar days:

> **[REFERENCE ONLY]**
```sql
transactions.transaction_timestamp >= dateadd(
    day, -29, cast(snapshot_date as datetime2(6))
)
and transactions.transaction_timestamp < dateadd(
    day, 1, cast(snapshot_date as datetime2(6))
)
```

Missing cards, missing tiers, and unrecognized tiers are exposed as statuses;
they are not silently changed to `Standard`. Candidate flags are NULL when a
valid active tier cannot be compared. A source-window flag is provided for
report filtering, but it does not prove upstream source completeness.

**Decision points:**

- **Transaction snapshot versus periodic snapshot:** keep transactions at
  transaction grain for event-level analysis; use the separate daily
  account-grain snapshot for daily rolling-spend/tier comparisons.
- **Snapshot reporting date:** configure `gold_snapshot_end_date` for the
  report's intended as-of date. Use `2026-11-09` for the generated exercise
  data; do not substitute today's date.
- **Account/card relationship:** the current data supports one active card per
  account. The model still avoids selecting an arbitrary card; its grain test
  fails if multiple active cards create duplicate account/day rows.
- **Thresholds:** use 2,000/5,000 only as provisional configurable values until
  the business owner confirms amounts, currency, and tier-transition policy.
- **Aggregate metrics:** keep total-account counts and mismatch rates out of
  the row-level fact. Define them as Power BI measures so filters and the
  selected snapshot date control aggregation.

#### Step 53d. Add Gold tests before executing the consumer build

**Goal:** test grain, relationships, classification, window sums, and dates.

**Reason and need:** a successfully created snapshot can still duplicate
accounts or misclassify tiers; SQL execution and data validation are separate gates.

**When and why used:** after defining the fact, discover its tests locally;
execute the build only after Landing, Bronze, and Silver pass live acceptance.

**Quality checks:** YAML tests cover required/unique keys, dimension
relationships, tier/status values, and fact grain. Singular tests check one
row per account/date, the rolling-window sum, tier classification, and
event-date SCD2 key alignment, and the configured snapshot end date. These
tests are executable checks, not a substitute for a successful live build.

**Local acceptance:** `dbt parse` and `dbt ls --select path:models/030_Gold
path:tests/gold` recognize the Gold resources. A live Gold compile/build is
not acceptance yet: the upstream Landing contract and Silver relations must
first be repaired and pass their gates. No Gold data has been published.

**Next step:** run the upstream dbt acceptance tests against the updated
Landing. If they pass, build and validate Bronze/Silver in dependency order
before attempting Gold. Do not skip directly to Gold or treat a passing local
parse as proof of live data quality.

### Iteration 54. Complete the Landing source contract

**Goal:** ensure every Landing source table exists with the batch, load, and
source-file metadata required by dbt snapshots, freshness checks, and lineage.

**Reason and need:** adding only the missing customer-address table would leave the other
source tables without the `meta_batch_timestamp` required by the shared dbt
source freshness configuration. The loader attaches metadata; choosing each
source and target explicitly lets the
missing table and the existing four tables be refreshed in separate,
controlled writes.

**When and why used:** only when endpoint inspection reproduces the missing
Landing contract from Iteration 52. Skip this repair for a complete fresh load;
otherwise use one explicit batch for all invocations below before rerunning gates.

Before Step 1, the goal is to create only the missing address relation. This
isolates the repair from existing tables; use the source's exact file prefix
so the loader selects the intended entity.

**Step 1 — Load customer address only.** Run the loader with
`p_in_table_name=CustomerAdress`. The spelling follows the source CSV prefix;
the derived target is `dbo.ld_oys_customeradress`. This creates the missing table
without overwriting the other four Landing tables.

Before Step 2, the goal is to align the four existing relations with the
metadata contract. This is needed for freshness and observation timing; use
the same explicit folder as Step 1 so a newer delivery cannot mix batches.

**Step 2 — Add metadata to the other four tables.** Run the loader with
once for each of Customer, Account, DebitCard and Transaction_Ledger, with
the corresponding `p_in_table_name` values from the config table below.
Use the same explicit batch each time. The customer-address
table is not rewritten in this step.

Before Step 3, the goal is to prove the repair rather than infer it from
notebook success. Check physical columns and batch aggregates now because
the upstream dbt gate will read these exact relations next.

**Step 3 — Verify the Landing contract.** Read the table catalog and bounded
aggregates; confirm all five tables exist, all three metadata columns are
present, and every table reports the same `meta_batch_timestamp`.

**Historical acceptance result:** the earlier multi-entity loader completed
both runs. The read-only verification returned the former address table name:

| Landing table | Rows | Batch timestamp | Source files |
|---|---:|---|---:|
| `ld_oys_customer` | 102 | `2026-11-17 08:00:03` | 1 |
| `ld_oys_customeraddress` | 194 | `2026-11-17 08:00:03` | 1 |
| `ld_oys_account` | 102 | `2026-11-17 08:00:03` | 1 |
| `ld_oys_debitcard` | 102 | `2026-11-17 08:00:03` | 1 |
| `ld_oys_transaction_ledger` | 4,840 | `2026-11-17 08:00:03` | 1 |

All five tables contain `meta_batch_timestamp`, `meta_load_timestamp`, and
`meta_source_file`. No dbt snapshots, dbt models, or Gold data were run or
changed by this step.

**Next step:** run `silver_upstream_checks`. Stop on any failure; only after
the upstream tests pass should the development Bronze snapshots/ledger and
Silver acceptance build be considered.

### Iteration 55. Pass the upstream gate and build Bronze history

**Goal:** prove that Landing and Bronze satisfy every assumption Silver relies
on before any Silver model is written.

**Reason and need:** a green Silver build on top of incomplete Bronze would only move the
problem downstream. The `silver_upstream_checks` selector is the agreed gate.

**When and why used:** after repairing a verified missing-input condition,
create missing Bronze history from the validated complete batch, then rerun
the full gate. Do not treat the historical missing-table errors as passes.

Before Step 1, the goal is a read-only diagnosis of remaining failures. It is
needed to distinguish unsafe data from absent relations; inspect the result
before deciding whether the targeted snapshot creation in Step 2 applies.

**Step 1 — Run the gate first, read-only.**

> **[REFERENCE ONLY]**
```powershell
cd dbt_oyster_path
& '..\.venv\Scripts\dbt.exe' test --selector silver_upstream_checks --target dev --profiles-dir .
```

All Landing source tests passed. Tests on the account and debit-card snapshots
could not run because those snapshot tables did not exist yet: a missing
relation, not a data defect.

Before Step 2, the goal is to create the missing history and align all four
observations. Proceed only when missing snapshot relations explain the gate
failure and the Landing tests passed; afterwards rerun the gate before Silver.

**Step 2 — Build all four snapshots from the same batch.**

> **[REFERENCE ONLY]**
```powershell
& '..\.venv\Scripts\dbt.exe' snapshot --threads 1 --target dev --profiles-dir .
```

All four snapshots run, not only the missing two, so every SCD2 history has
observed the same Landing batch. Snapshots are idempotent: unchanged rows
open no new versions.

**Decision point — parallelism on Fabric Warehouse.** With `threads: 4`,
concurrent snapshot transactions can deadlock on Warehouse metadata locks.
Use `--threads 1` for snapshot and build runs that write several tables;
the volume here makes the cost negligible.

**Observed acceptance result:** gate 27/27 passed. Bronze holds 102 / 194 /
102 / 102 current versions (customer / address / account / card), all with
`dbt_valid_from = 2026-11-17 08:00:03` and `dbt_valid_to = 9999-12-31`.

### Iteration 56. Choose an initial-load history policy

**Goal:** let events that happened before the first observation resolve to a
dimension version, without hiding that this is an assumption.

**Reason and need:** every first version starts at the batch time (2026-11-17), but the
transactions span 2026-10-09 to 2026-11-09. Under strict observation
semantics (Iteration 49) every transaction would be `no_account_history`, and
the Gold snapshot would carry no tier for any account. The sources contain no
business effective date (for example an account opening date) to use instead.

**When and why used:** after observing strict-policy attribution, choose the
initial-load assumption explicitly before report acceptance. Develop the
setting, shared expressions, and dimension projections in that order; rebuild
dependent facts together and compare inferred flags with true observation times.

**Decision point — how to treat time before the first observation:**

| Option | Behaviour | When to use |
|---|---|---|
| A. Strict observation | No coverage before the first snapshot; facts stay unresolved | Audit-grade history where assumptions are unacceptable |
| B. Inferred initial history (chosen) | Each key's first version starts at `0001-01-01` and is flagged | Initial load of an existing system (Kimball initial-load practice) |
| C. Rewrite the batch timestamp | Pretend the batch arrived earlier | Never: it falsifies lineage metadata |

Before Change 1, the goal is to make inference a visible project choice,
not an implicit SQL assumption. Add the setting when the policy is approved
so developers can deliberately test strict and inferred behavior.

**Change 1 — make the policy a project setting** in `dbt_project.yml`:

> **[REFERENCE ONLY]**
```yaml
vars:
  # Initial-load policy: extend each business key's first observed version
  # back to 0001-01-01 and flag it with is_inferred_start.
  silver_infer_initial_history: true
```

Before Change 2, the goal is to keep inferred boundaries and their flags
consistent across dimensions. Define the shared expressions after the setting
exists; both builders will consume them instead of copying policy branches.

**Change 2 — define the policy once** in `macros/initial_history_policy.sql`.
`version_group = 1` is the first observed version of a business key:

> **[REFERENCE ONLY]**
```sql
{% macro inferred_valid_from(alias) %}
    {%- if var('silver_infer_initial_history', false) -%}
    case when {{ alias }}.version_group = 1
        then cast('0001-01-01' as datetime2(6))
        else {{ alias }}.valid_from
    end
    {%- else -%}
    {{ alias }}.valid_from
    {%- endif -%}
{% endmacro %}

{% macro inferred_start_flag(alias) %}
    {%- if var('silver_infer_initial_history', false) -%}
    cast(case when {{ alias }}.version_group = 1 then 1 else 0 end as bit)
    {%- else -%}
    cast(0 as bit)
    {%- endif -%}
{% endmacro %}
```

Before Change 3, the goal is to expose assumed starts without changing
observed-key identity. Apply the macros after they parse, retain observation
time, then rebuild dimensions and facts so all lookups use the same policy.

**Change 3 — apply it in both dimension builders**
(`coalesce_observed_dimension` for account/card, and `s_dim_customer`):

> **[REFERENCE ONLY]**
```sql
    {{ inferred_valid_from('versions') }} as valid_from,
    versions.valid_to,
    versions.valid_from as observed_valid_from,
    {{ inferred_start_flag('versions') }} as is_inferred_start,
```

Unknown members get `observed_valid_from = 0001-01-01` and
`is_inferred_start = 0`. The Gold dimensions project both new columns, and
`not_null` tests cover them in Silver and Gold.

**Design rules behind the change:**

- Only the first version is extended. Later changes keep their observed start,
  so real SCD2 history is not distorted.
- The surrogate key is still hashed from the *observed* start. Keys therefore
  stay stable if the policy is switched off.
- Inferred data is always flagged (`is_inferred_start`) and the true
  observation time is preserved (`observed_valid_from`), so reports can
  separate assumed from observed coverage.

**Acceptance:** `dbt parse` passes and the compiled SQL contains the
`version_group = 1` branch.

### Iteration 57. Migrate the protected development ledger schema

**Goal:** bring the development transaction ledger onto the current Landing
contract, including `meta_batch_timestamp`.

**Reason and need:** the ledger was created before Iteration 54 and is append-only with
`full_refresh=false`. That protection is deliberate, but it also means dbt will
not add the new column. All 4,840 existing ledger rows are present in Landing,
so rebuilding loses no events.

**When and why used:** only for this verified legacy development schema,
after proving every stored event is recoverable from the chosen Landing input.
Skip on a fresh current-schema ledger. Never generalize the recorded 4,840-row
recovery condition to other runs or production; use a reviewed migration there.

**Decision point — schema change on a protected append-only table:**

| Option | Effect |
|---|---|
| Dev-only drop and rebuild (chosen for dev) | Clean table, metadata on every row; protection stays in the model |
| `on_schema_change='append_new_columns'` | Column added, but existing rows keep NULL metadata |
| Production | Controlled migration: `ALTER TABLE` plus a reviewed backfill, never a drop |

**Change — a guarded development macro** in `macros/dev_drop_relation.sql`:

> **[REFERENCE ONLY]**
```sql
{% macro dev_drop_relation(schema, identifier) %}
    {% if target.name != 'dev' %}
        {{ exceptions.raise_compiler_error("dev_drop_relation is allowed only on target 'dev', got '" ~ target.name ~ "'.") }}
    {% endif %}
    {% if not schema.startswith('dev_') %}
        {{ exceptions.raise_compiler_error("dev_drop_relation only drops relations in dev_* schemas, got '" ~ schema ~ "'.") }}
    {% endif %}
    {% set relation = adapter.get_relation(database=target.database, schema=schema, identifier=identifier) %}
    {% if relation is none %}
        {{ log("Relation " ~ schema ~ "." ~ identifier ~ " does not exist; nothing to drop.", info=true) }}
    {% else %}
        {% do adapter.drop_relation(relation) %}
        {{ log("Dropped " ~ relation, info=true) }}
    {% endif %}
{% endmacro %}
```

Two guards (target name and `dev_` schema prefix) make an accidental
production drop a compile error.

> **[REFERENCE ONLY]**
```powershell
& '..\.venv\Scripts\dbt.exe' run-operation dev_drop_relation --args "{schema: dev_bronze, identifier: b_oys_transaction_ledger}" --target dev --profiles-dir .
& '..\.venv\Scripts\dbt.exe' run --select b_oys_transaction_ledger --target dev --profiles-dir .
```

**Acceptance:** the ledger is rebuilt with 4,840 rows and all three metadata
columns.

### Iteration 58. Build Silver and Gold, then reconcile independently

**Goal:** build both layers and prove that the Gold result is correct, not only
that the commands succeeded.

**Reason and need:** model tests need live execution, and an independent
recalculation can expose shared assumptions that a model-shaped test would miss.

**When and why used:** after the upstream gate, history policy, and any
applicable schema repair are accepted, build Silver before Gold and retain
the reconciliation evidence used to define semantic-model acceptance numbers.

> **[REFERENCE ONLY]**
```powershell
& '..\.venv\Scripts\dbt.exe' build --selector silver --threads 1 --target dev --profiles-dir .
& '..\.venv\Scripts\dbt.exe' build --select path:models/030_Gold path:tests/gold --threads 1 --target dev --profiles-dir .
```

`dbt build` runs each model's tests right after the model, so a failing
dimension stops its dependants.

**Observed acceptance result:**

| Check | Result |
|---|---|
| Silver build | 129/129 passed |
| Gold build | 72/72 passed |
| `s_fct_transaction` lookup status | 4,840 `matched` / `matched` |
| Inferred first versions | 102 account, 102 customer, 102 card |
| Daily snapshot span | 2026-10-09 to 2026-11-09, 32 days |
| Accounts per snapshot day | 102 on every day (3,264 rows) |

Tier distribution on 2026-11-09 (thresholds 2,000 / 5,000, not yet
business-approved):

| Actual tier | Calculated tier | Alignment | Accounts |
|---|---|---|---:|
| Gold | Standard | misaligned (downgrade) | 22 |
| Gold | Platinum | misaligned (upgrade) | 17 |
| Gold | Gold | aligned | 17 |
| Platinum | Platinum | aligned | 13 |
| Standard | Standard | aligned | 13 |
| Standard | Gold | misaligned (upgrade) | 10 |
| Platinum | Gold | misaligned (downgrade) | 10 |

**Independent reconciliation:** recompute the 30-day spend for 2026-11-09
directly from Silver, outside the Gold model logic, and compare:

> **[REFERENCE ONLY]**
```sql
with ref_spend as (
  select account_id, sum(cast(amount as decimal(38,4))) as spend
  from dev_silver.s_fct_transaction
  where transaction_timestamp >= '2026-10-11'
    and transaction_timestamp <  '2026-11-10'
  group by account_id
), g as (
  select account_id, rolling_30_day_spend, calculated_spending_tier
  from dev_gold.g_fct_account_tier_daily_snapshot
  where snapshot_date = '2026-11-09'
)
select count(*) as accounts,
  sum(case when abs(coalesce(r.spend, 0) - g.rolling_30_day_spend) > 0.01
      then 1 else 0 end) as spend_mismatch,
  sum(case when (case when coalesce(r.spend, 0) >= 5000 then 'Platinum'
                      when coalesce(r.spend, 0) >= 2000 then 'Gold'
                      else 'Standard' end) <> g.calculated_spending_tier
      then 1 else 0 end) as tier_mismatch
from g
left join ref_spend as r on r.account_id = g.account_id;
```

Result: 102 accounts, 0 spend mismatches, 0 tier mismatches; both sides total
389,823.91. Early snapshot days have `has_full_30_day_source_window = 0`
because the data starts on 2026-10-09; report pages should filter or label them.

**Next step:** make the plain full build reliable (Iteration 59), then build
the Power BI semantic model on the Gold tables.

### Iteration 59. Make the default full build deterministic

**Goal:** `dbt build --profiles-dir .` must succeed without extra flags, so
every developer and scheduler runs the same way.

**Reason and need:** with the original `threads: 4`, the full build (233 nodes) failed with
deadlock victims on snapshots, Silver staging views, and Gold tables. Passing
`--threads 1` by hand worked, but a safety setting that depends on remembering
a flag is not a safety setting. Concurrency belongs in the profile.

**When and why used:** after measuring the serial development build, put
the tested setting in both profiles before wrapping the command in a notebook
or pipeline. In this checkout it is already set; verify rather than resetting it.

**Decision point — parallelism versus reliability:**

| Option | Trade-off |
|---|---|
| `threads: 1` (chosen) | Serial DDL, no lock contention; about 3 minutes for the full project |
| `threads: 4` with retries | Faster when it works, but failures cascade into skipped dependants |
| Split runs (snapshots serial, models parallel) | More orchestration for little gain at this volume |

**Change** in `profiles.yml`, for both `dev` and `prod`:

> **[REFERENCE ONLY]**
```yaml
      threads: 1  # Fabric Warehouse deadlocks on parallel DDL; see walkthrough Iteration 59
```

Revisit when data volume makes run time matter; measure deadlocks before
raising the value.

**Observed acceptance result:** `dbt build --profiles-dir .` reports
`Concurrency: 1 threads (target='dev')` and passes 233/233 (snapshots, Bronze,
Silver, Gold, and all tests).

**Next step:** build the Power BI semantic model on the Gold tables and author
the report described at the end of the exercise document.

### Iteration 60. Design the semantic model and report (plan, not yet built)

**Goal:** agree on the semantic model, measures, and report layout before
creating anything, so the report reproduces verifiable numbers for the
2026-11-09 as-of date.

**Reason and need:** the exercise document's final chapter (Semantic Model & Power BI
Report Creation) targets a differently named table set and quotes example
figures (37.0%, "27 Platinum vs 10 Gold") from another dataset. Mapping it to
our Gold contract first prevents wrong relationships and, above all, wrong
aggregation of a snapshot fact.

**When and why used:** after Gold reconciliation, use the sequence below as
a design-to-implementation exercise. Validate DAX against the tested as-of
data before adding visuals; model/report creation is not claimed by this guide.

**Status:** design only. No semantic model, measure, or report exists yet.

#### Build sequence

Read the context for each proposed step before performing its matching row
in the action table. Complete and check one model responsibility at a time.

| Step | Goal | Reason and need | When and why used |
|---|---|---|---|
| 1 | Create the intended Direct Lake model | A verified Gold source and explicit model identity prevent accidental binding to another environment | After Gold acceptance, establish the model that owns reporting semantics |
| 2 | Add only the mapped tables and friendly names | Consumers need a recognizable contract, not every Warehouse object | Before relationships, inspect source columns and key types |
| 3 | Add single-direction relationships and mark Date | Correct cardinality and filter paths prevent duplicated or ambiguous aggregation | Once tables exist, validate keys and date filtering before measures |
| 4 | Hide technical fields and apply formats | Surrogate keys and raw lineage should not become accidental report groupings | Before report authoring, keep business fields and inference indicators usable |
| 5 | Create and query the measures | Rolling daily snapshots are semi-additive and require an explicit as-of date | After relationships, verify KPI totals and filtered segments before any visual |
| 6 | Build and reconcile visuals | A correct measure can still be misused by a legend, slicer, or visual field assignment | After DAX checks pass, test the full report against the listed expected results |
| 7 | Decide and test security separately | Missing source security fields cannot be invented, and Direct Lake mode affects the security design | Before sharing beyond the approved audience, obtain requirements and test access |

| # | Step | Where |
|---|---|---|
| 1 | Create a Direct Lake semantic model `sm_OysterBank_Analytics` from the `dev_gold` schema | Fabric workspace, Warehouse → New semantic model |
| 2 | Add the tables with friendly names | Table mapping below |
| 3 | Create 1:N relationships with single direction; mark the date table | Model view |
| 4 | Hide technical columns; set formats | Model view |
| 5 | Create measures in a dedicated `_Measures` table with display folders | Measures below |
| 6 | Build the report page: KPI cards, 100% stacked bar, donut, date slicer | Report layout below |
| 7 | Security (RLS) | Separate decision, see decision points |

#### Table mapping

| Model table | Source (`dev_gold`) | Role |
|---|---|---|
| **Account Tier Snapshot** | `g_fct_account_tier_daily_snapshot` | Main fact; grain: account × day |
| Account | `g_dim_account` | SCD2 dimension |
| Customer | `g_dim_customer` | SCD2 dimension |
| Debit Card | `g_dim_debitcard` | SCD2 dimension |
| Date | `g_dim_date` | Date table (Mark as date table on `calendar_date`) |
| *(optional)* Transaction, Time | `g_fct_transaction`, `g_dim_time` | Later transaction drill-down page |

The document's `gold_fact_periodic_spend_snapshot` corresponds to our
`g_fct_account_tier_daily_snapshot`: the purpose-made table without
aggregate metrics. Aggregation happens in the measures.

**Relationships** (all one-to-many, single direction, dimension filters fact):

> **[REFERENCE ONLY]**
```
Date[date_key]                  1 ──► N  Account Tier Snapshot[date_key]
Account[account_key]            1 ──► N  Account Tier Snapshot[account_key]
Customer[customer_key]          1 ──► N  Account Tier Snapshot[customer_key]
Debit Card[debitcard_key]       1 ──► N  Account Tier Snapshot[debitcard_key]
```

A read-only check confirmed that the snapshot fact has no NULL keys and no
orphan keys against any of the four dimensions.

**Hide:** every `*_key` column, `valid_from`, `valid_to`,
`observed_valid_from`, the `meta_*` columns, and `is_unknown`. Keep
`is_inferred_start` visible so users can see where a version start was assumed.

#### Measures

**Key rule — the snapshot fact is semi-additive.** The document's
`Total Spend = SUM(Rolling30DaySpend)` would add the rolling totals of every
day in the selection. Likewise a `DISTINCTCOUNT` filtered on `Misaligned`
would count an account that was misaligned on *any* of the 32 days. Every
measure therefore evaluates on the **last snapshot date** of the current
selection.

> **[REFERENCE ONLY]**
```dax
-- Display folder: 0 Context
Latest Snapshot Date =
CALCULATE (
    MAX ( 'Account Tier Snapshot'[snapshot_date] ),
    ALL ( 'Account Tier Snapshot' ),
    VALUES ( 'Date'[calendar_date] )
)

-- Display folder: 1 Cardholders
Total Cardholders =
VAR _asOf = [Latest Snapshot Date]
RETURN
    CALCULATE (
        DISTINCTCOUNT ( 'Account Tier Snapshot'[account_id] ),
        'Date'[calendar_date] = _asOf,
        KEEPFILTERS ( 'Account Tier Snapshot'[actual_card_status] = "active" )
    )

Misaligned Cardholders =
CALCULATE (
    [Total Cardholders],
    KEEPFILTERS ( 'Account Tier Snapshot'[alignment_status] = "misaligned" )
)

Aligned Cardholders =
CALCULATE (
    [Total Cardholders],
    KEEPFILTERS ( 'Account Tier Snapshot'[alignment_status] = "aligned" )
)

-- Display folder: 2 Tier alignment
Tier Mismatch Rate =
DIVIDE ( [Misaligned Cardholders], [Total Cardholders] )

Upgrade Candidates =
CALCULATE (
    [Total Cardholders],
    KEEPFILTERS ( 'Account Tier Snapshot'[upgrade_candidate] = TRUE () )
)

Downgrade Candidates =
CALCULATE (
    [Total Cardholders],
    KEEPFILTERS ( 'Account Tier Snapshot'[downgrade_candidate] = TRUE () )
)

-- Display folder: 3 Spend
Rolling 30-Day Spend =
VAR _asOf = [Latest Snapshot Date]
RETURN
    CALCULATE (
        SUM ( 'Account Tier Snapshot'[rolling_30_day_spend] ),
        'Date'[calendar_date] = _asOf
    )

Avg Rolling Spend per Cardholder =
DIVIDE ( [Rolling 30-Day Spend], [Total Cardholders] )
```

**Why these patterns:**

- `ALL(fact)` plus `VALUES(Date)`: the "latest day" depends only on the date
  filter. A legend segment (for example `aligned`) can never fall back to an
  earlier day just because it has no rows on the last day.
- `KEEPFILTERS`: the `alignment_status` legend filter in the 100% stacked bar
  is intersected, not overwritten, so the bars split correctly.
- `DIVIDE` without a third argument returns blank rather than a misleading
  0% when there is no data.
- Formats: `Tier Mismatch Rate` as `0.0%`, counts as `#,0`, spend as `#,0.00`.

#### Report layout and expected results (as-of 2026-11-09)

Add a `Date[calendar_date]` slicer (Between), defaulting to 2026-10-09 –
2026-11-09. All measures then show the 2026-11-09 state.

| Visual | Fields | Expected value |
|---|---|---|
| Card "TOTAL ACTIVE CARDHOLDERS" (soft blue) | `[Total Cardholders]` | **102** |
| Card "MISMATCHED TIER RATE" (soft red, %) | `[Tier Mismatch Rate]` | **57.8%** (59/102) |
| Card "UPGRADE CANDIDATES" (soft green) | `[Upgrade Candidates]` | **27** |
| *(recommended 4th)* Card "DOWNGRADE CANDIDATES" | `[Downgrade Candidates]` | **32** |

**100% stacked bar chart (bottom left).** Y-axis
`Account Tier Snapshot[actual_card_tier]`, X-axis `[Total Cardholders]`,
legend `Account Tier Snapshot[alignment_status]`, data labels as percentages.

| Actual tier | Total | Misaligned | Rate |
|---|---:|---:|---:|
| Gold | 56 | 39 | 69.6% |
| Platinum | 23 | 10 | 43.5% |
| Standard | 23 | 10 | 43.5% |

**Donut chart (bottom right).** Legend
`Account Tier Snapshot[calculated_spending_tier]`, values
`[Misaligned Cardholders]`. The donut has no native centre label: place a
transparent card showing `[Tier Mismatch Rate]` over its centre.

| Calculated tier | Misaligned |
|---|---:|
| Standard (down from Gold) | 22 |
| Gold (10 up from Standard, 10 down from Platinum) | 20 |
| Platinum (up from Gold) | 17 |

**Recommended addition:** a line chart of `[Tier Mismatch Rate]` over
`Date[calendar_date]` for all 32 days. It shows why the daily snapshot exists:
the mismatch rate changes from day to day.

The document's 37.0% and "27 Platinum vs 10 Gold" are illustrative figures
from another dataset. The values above, derived from our Gold data for
2026-11-09, are the acceptance criteria.

#### Decision points

| Decision | Options | Recommendation |
|---|---|---|
| Direct Lake mode | *On OneLake*: no DirectQuery fallback, fast. *On SQL endpoint*: honours Warehouse RLS/DDM, but falls back to DirectQuery | **On OneLake**, with security in the model |
| Dynamic data masking on `TaxID` (document) | Source has no `TaxID` column | Skip and record the gap |
| RLS on `CustomerType` (document) | Source has no such field. Skip, or a demo role on `permanent_country` | Skip in the first iteration; add a demo role as a separate step if required |
| Full 30-day window | On 2026-11-09, `has_full_30_day_source_window = 1` for 87 of 102 accounts; the document's KPIs count all accounts | Count all 102; expose the flag as a slicer or tooltip |
| Source schema | `dev_gold` now | Bind production only after fixing the prod target in `profiles.yml` |
| Transaction page | Include `Transaction` fact now or later | Later, once the first page is accepted |

#### How it will be built

Create the model (tables, relationships, measures, formats) directly in the
workspace, then run DAX queries to confirm the measures return the expected
values above before any visual is built. Report visuals are assembled in the
Fabric report editor with the field assignments listed here.

**Next step:** create the semantic model as designed (Direct Lake on OneLake,
without RLS/DDM) and validate the measures with DAX queries.



> **DAY 6 — CORE SESSION:** connect the accepted layer steps in a simple master pipeline and verify one Gold output. Full CI/CD, reporting, and RLS are extensions.

## Part XI. Orchestrate the end-to-end run

> **Current code:** see [Pipeline and reporting artifacts](#6-pipeline-and-reporting-artifacts)
> for the checked-in master, its Azure DevOps dbt runner and the unresolved
> runtime prerequisites. The sequence below is historical.

The source document ends with an Azure Data Factory master pipeline that
chains three steps on success: generate data, land raw files, run dbt. This
part rebuilds that idea in Fabric, one small iteration at a time. Each
iteration reuses artefacts that are already tested; no new transformation
logic is written inside the pipeline.

### Architecture: master, child pipelines, and notebooks

The pipeline is the **orchestrator**, not the data-processing implementation.
In this project the master invokes child pipelines, and the children invoke
notebooks through Notebook activities; the notebooks do not invoke the
pipelines. The master also contains a native semantic-model refresh activity.
This division makes the control flow visible in Fabric while keeping executable
Python, Spark, and dbt logic in independently testable items.

| Item | Purpose and responsibility |
|---|---|
| Master: [`pl_fl_master`](../../fabric-artifacts/030_Pipelines/020_Flows/e316df99-b1e8-b45a-430b-9968433f6858.DataPipeline/pipeline-content.json) | Provides the overall entry point and orders generation, Landing, DW build, and semantic-model refresh. It waits for the children and uses success dependencies so a failed step does not start its downstream step. The tutorial's earlier workspace master is called `pl_Master_Core`. |
| Raw child: [`pl_jb_landing_raw`](../../fabric-artifacts/030_Pipelines/040_Jobs/010_Landing_Raw/pl_jb_landing_raw.DataPipeline/pipeline-content.json) | Wraps sample-data generation as an independently runnable unit and passes `p_simulate_changes` to the generator. The historical workspace name is `pl_Landing_Raw_Core`. |
| Landing child: [`pl_jb_landing_delta`](../../fabric-artifacts/030_Pipelines/040_Jobs/020_Landing_delta/pl_jb_landing_delta.DataPipeline/pipeline-content.json) | Resolves one batch, reads and filters the load configuration, and routes active sources to the CSV or JSON loader. The parallel loop uses a maximum batch count of two; an unsupported format fails explicitly. The historical workspace name is `pl_Landing_Delta_Core`. |
| DW child: [`pl_jb_create_dw`](../../fabric-artifacts/030_Pipelines/040_Jobs/pl_jb_create_dw.DataPipeline/pipeline-content.json) | Exposes the dbt runner and its inputs as a separately runnable Warehouse build and test step. The historical workspace name is `pl_Create_DW_Core`. |

Separate children split the workflow into smaller, easier-to-understand
units. Each child can be tested independently with controlled inputs and
its own acceptance checks, making failures easier to isolate than in one
large pipeline. An operator can also diagnose and rerun a layer without
automatically repeating every earlier layer. A rerun still needs deliberate
inputs: for example, specify the original Landing batch rather than relying
on latest if the same delivery must be replayed. A successful child rerun
does not automatically resume the remaining master activities.

The notebooks called by these children perform the actual work:

| Notebook | Purpose |
|---|---|
| [`nb_generate_deterministic_sample_data`](../../fabric-artifacts/040_Notebooks/030_Framework_notebooks/010_Landing_raw/nb_generate_deterministic_sample_data.Notebook/notebook-content.py) | Produces reproducible synthetic source files in a batch folder; the change-simulation parameter lets snapshot and incremental behavior be tested. |
| [`nb_resolve_landing_batch`](../../fabric-artifacts/040_Notebooks/030_Framework_notebooks/020_Landing_delta/nb_resolve_landing_batch.Notebook/notebook-content.py) | Selects and validates the requested or latest batch once and returns its folder through `notebookutils.notebook.exit`. All loaders therefore use the same batch even if a newer one arrives during the run. |
| [`nb_csv_load_source_to_ld`](../../fabric-artifacts/040_Notebooks/030_Framework_notebooks/020_Landing_delta/nb_csv_load_source_to_ld.Notebook/notebook-content.py) | Loads a configured CSV entity into a Landing Delta table, checks the input and written data, and adds batch, load-time, and source-file metadata. It does not validate business keys or required business columns. |
| [`nb_json_load_source_to_ld`](../../fabric-artifacts/040_Notebooks/030_Framework_notebooks/020_Landing_delta/nb_json_load_source_to_ld.Notebook/notebook-content.py) | Validates and flattens nested transaction JSON into Landing Delta, with the same metadata. Its current JSON support is limited to `Transaction_Ledger`. |
| [`nb_run_dbt`](../../fabric-artifacts/040_Notebooks/030_Framework_notebooks/040_dbt/nb_run_dbt.Notebook/notebook-content.py) | Sets up the pinned dbt runtime, obtains the project and credentials, refreshes the Lakehouse SQL endpoint metadata when configured, runs dbt, and persists run artifacts. Errors are raised to the calling pipeline. The SQL endpoint refresh lets dbt see the latest Landing Delta versions; it is not a semantic-model refresh. |

**Why notebooks here?** They provide a parameterized Fabric execution
environment with Python, Spark, Lakehouse access, and notebook utilities.
That is useful for reusable batch selection, format-specific validation and
Delta writes, and the custom dbt setup, authentication, and subprocess. They
can also be run and inspected independently before pipeline integration.
The pipeline remains responsible for dependencies, routing, parameters, and
monitoring rather than embedding those processing details in activity
expressions. Notebook exceptions make the activity fail and propagate failure
to the waiting caller.

This is a choice for these requirements, not a rule that every activity needs
a notebook: Lookup, Filter, ForEach, Switch, and semantic refresh are native
activities here. Notebook sessions have startup and capacity costs, and the
dbt runner owns package installation, cloning, and authentication code. A
native activity, Fabric dbt job, or external runner may be preferable when it
meets the requirements with less operational overhead.

**Current export versus historical run:** the checked-in master includes
`Refresh semantic model` after the DW step, but `Generate Data` is inactive
and marked as succeeded. Thus a successful master run does not by itself
prove that fresh sample data was generated. The refresh is configured to wait
for completion, but its model and connection bindings and actual outcome
must be verified in the target workspace. See the master input and security
notes in Iteration 63 before running it with a real credential.

### Iteration 61 (O1). Map the document to Fabric and decide how dbt runs

**Goal:** decide, before creating any item, what each document step becomes
in Fabric and under which identity dbt runs.

**Reason and need:** the document uses a Databricks notebook, a Copy Data activity and
"Publish All". Copying it literally would bypass the loader's validation and
`meta_*` columns, and would leave the dbt identity undefined.

**When and why used:** after the manual full build passes, choose the runner,
identity, and secret mechanism before creating the DW child. The existing raw child should already be available; the Landing child should
be accepted from L1-L2. Reuse those items rather than recreating them.

| Document | Fabric implementation | Reason |
|---|---|---|
| ADF / Synapse Studio | Fabric Data pipeline `pl_master_orchestration` | One control plane, in the same workspace as the data |
| `01_Generate_Data` (Databricks) | Notebook activity, `nb_generate_deterministic_sample_data` | Existing, tested notebook |
| `02_Landing_Raw` (Copy Data) | Notebook activity, `nb_csv_load_source_to_ld` | Copy Data neither validates nor writes batch metadata |
| `03_Run_dbt_Notebook` | Notebook activity, `nb_run_dbt` (new): clone from Azure DevOps, then `dbt build` | Chosen run method |
| Green "On success" arrows | On success dependencies | Landing, then Bronze, Silver, Gold |
| Validate, Debug, Publish All | Validate, Run, Save, then commit through Git integration | Fabric has no publish step |

Target flow:

> **[REFERENCE ONLY]**
```text
pl_master_orchestration  (triggered manually)
  01_generate_data  --on success-->  02_landing_raw  --on success-->  03_run_dbt
  (generator)                        (validating loader)               (nb_run_dbt: refresh Lakehouse SQL endpoint metadata, then dbt build)
                                                                         --on success-->  04_refresh_semantic_model
                                                                                         (sm_reporting)
```

Iteration 63 (O3) creates one pipeline per layer and `pl_Master_Core`.
Iteration 64 (O4) adds its dbt/DW child pipeline. The historical O1-O4 run
did not include semantic-model refresh; the current master export includes
that activity, whose deployment and execution must be verified separately.

`nb_run_dbt` performs these steps:

1. Install the runner's constraints, `dbt-fabric==1.11.1` and `dbt-core<1.12`,
   matching the local environment.
2. Read the Azure DevOps token passed at run time. For the verified run this
   was a short-lived PAT with *Code: Read* scope.
3. Shallow-clone `main` from
   `https://dev.azure.com/pulze-azure-devops/Oyster/_git/Oyster`. The token
   travels only in an HTTP header; it is never put in the URL or printed.
4. Refresh the Lakehouse SQL endpoint metadata through the Fabric
   `refreshMetadata` API. This makes the latest Landing Delta versions visible
   to dbt sources; it is a metadata refresh, not a separate DW refresh.
5. Generate a temporary dbt profile from the checked-in `profiles.yml`.
   A small `TokenCredential` implementation supplies the SQL access token
   acquired from `notebookutils.credentials.getToken` to the dbt subprocess
   through the adapter's `token_credential` authentication mode. Run
   `dbt build` against the `dev` target with `threads: 1`.
6. Copy the run results and dbt log to Lakehouse Files as run artefacts.
7. Raise an exception when dbt fails, so the pipeline activity fails.

The dbt `build` creates or updates the Warehouse objects and data; there is no
separate DW refresh step. The exported master places semantic-model refresh
after `DW create and test` succeeds and configures it to wait for completion.
Verify the model and connection bindings and the actual refresh in the
target workspace.
See Microsoft's
[Semantic model refresh activity documentation](https://learn.microsoft.com/en-us/fabric/data-factory/semantic-model-refresh-activity).

#### Decision point: which run method

| Option | Pros | Cons |
|---|---|---|
| A. Fabric dbt job item | Native, no install step, supports SPN/managed identity | Newer item type, less control over the runtime |
| **B. Notebook (chosen)** | Full control, same commands as locally, easy to debug | Installs packages per run; we own the clone and auth code |
| C. External runner (Azure DevOps agent) | Natural fit for CI | A second runtime to operate; the orchestration leaves Fabric |

#### Decision point: under which identity dbt runs

The notebook calls `notebookutils.credentials.getToken` for the executing
identity's SQL token, then exposes it to the separate dbt process through a
runtime-generated `TokenCredential` and `authentication: token_credential`
profile. The dbt subprocess cannot call `notebookutils` directly. The profile
is temporary; it is not committed to the repository.

| | Now: developer's own identity | Target: technical identity |
|---|---|---|
| Warehouse auth | Runtime `token_credential` backed by the executing user's Entra token | Service principal (`ActiveDirectoryServicePrincipal`) or Fabric workspace identity |
| Azure DevOps auth | Short-lived PAT, scope *Code (Read)*, passed as a SecureString pipeline parameter | Service principal or managed identity added to the Azure DevOps organisation, no PAT |
| Trigger | Developer manually runs `pl_Create_DW_Core` in Fabric | Scheduled pipeline with a connection owned by the technical identity |
| Risk | Stops when the person leaves, the PAT expires or a policy changes; every data change is audited under a personal name | Independent of people; least privilege; clear audit trail |
| Fit | Development, training, manual demos | Test and production |

The developer-identity setup is accepted for this exercise only. The proper
solution is a technical identity, for four reasons:

- the run must not depend on one person's account, password, MFA or
  employment;
- permissions can be scoped to the job (write only the dbt schemas, read only
  the repository);
- the audit log shows "the pipeline changed the data", not a developer;
- nobody needs personal write access to production data.

When the notebook runs from a pipeline, the pipeline's execution identity is
used (for example, its last modifier), not necessarily the person who clicked
Run. Iteration 64 verified that `run_info.json` recorded the expected
developer identity.

#### Decision point: where the PAT comes from

No Key Vault is configured yet. The PAT is therefore supplied to the pipeline
as a `SecureString` parameter and passed to the notebook with `secureInput`;
it is never saved in the notebook or the repository.
The notebook code keeps a Key Vault branch (`notebookutils.credentials.getSecret`)
as a placeholder. Switching to it is a configuration change, not a rewrite.

**Best practices**

1. Orchestrate tested artefacts; do not put new logic in the pipeline.
2. Do not replace a loader with a plain Copy activity without preserving its
   metadata, error checks, and any format-specific validation.
3. One run equals one batch, and it is clear which batch was loaded.
4. Never store secrets in a notebook, a pipeline definition or Git. Prefer
   Key Vault; if a PAT is temporarily needed, pass it as a SecureString with
   the minimum scope and a short expiry, then revoke it after the test.
5. Pin dbt and adapter versions to match local development.
6. Keep `threads: 1` in every target, because Fabric Warehouse deadlocks on
   parallel DDL (Iteration 59).
7. Use a personal identity only for development; use a technical identity
   for test and production.

**Acceptance check:** every document step has a Fabric counterpart, and the
run method, the run identity, the secret source and the target technical
identity are recorded.

### Iteration 62 (O2). Decide how the loader selects the batch

**Goal:** make the batch the loader reads explicit and controllable, without
coupling the generator to the pipeline.

**Reason and need:** the generator only writes files into a new `yyyyMMddHHmmss` folder;
it returns nothing to its caller, just as a real source system would not. The
loader therefore decides which batch to read:

- `p_batch_folder` set: load exactly that folder (reload or replay);
- `p_batch_folder` empty: load the latest folder. Folder names are UTC
  timestamps, so the lexicographic maximum is the most recent batch.

**When and why used:** implement and test this input contract during L1-L2.
At this later orchestration checkpoint, verify the saved parameter marker
and selected batch before the master depends on the Landing child.

The loader's parameter cell was previously marked `# CELL`, not
`# PARAMETERS CELL`. Fabric therefore did not treat it as a parameter cell,
and a pipeline override of `p_batch_folder` would have been silently ignored.
The current source has the corrected marker.

**Loader parameter cell** (`nb_csv_load_source_to_ld`):

> **[REFERENCE ONLY]**
```python
# PARAMETERS CELL ********************

# Parameters (pipelines override these; in the Fabric UI this shows as the "Parameters" cell).
p_root_path = "Files/landing/oyster"
p_batch_folder = ""   # "" = latest batch folder (yyyyMMddHHmmss names sort chronologically); or e.g. "20261117080003" to reload a specific batch
p_in_table_name = ""  # CSV file prefix, e.g. "Customer"
p_debug = 0           # 1 = display a preview of the loaded table
```

The existing selection logic stays unchanged:

> **[REFERENCE ONLY]**
```python
batch_folders = [
    f.name.rstrip("/")
    for f in notebookutils.fs.ls(p_root_path)
    if f.isDir and re.fullmatch(r"\d{14}", f.name.rstrip("/"))
]
if not batch_folders:
    raise FileNotFoundError(f"No batch folders found under {p_root_path}")
if p_batch_folder and p_batch_folder not in batch_folders:
    raise FileNotFoundError(f"Batch folder {p_batch_folder} not found under {p_root_path}")
batch_folder = p_batch_folder or max(batch_folders)
```

**Pipeline wiring** (configured in O3): the loader activity exposes
`p_batch_folder` as a pipeline parameter with an empty default. A normal run
loads the latest batch; a replay passes a folder name.

#### Decision points

| Decision | Options | Choice |
|---|---|---|
| How the loader learns the batch | a) the generator returns the folder name and the pipeline passes it; b) the loader takes the latest folder unless a folder is given | **b)**: the generator stays a pure file producer, independent of the pipeline, and behaves like an external source. |
| Empty `p_batch_folder` | Latest folder, or an error | **Latest folder**; an unknown explicit folder fails the run |
| Replay of an older batch | Not supported, or an explicit parameter | **Explicit parameter** |

Trade-off of b): "latest" is only safe when one run at a time writes and reads
the landing folder. A concurrent run or a manual upload between generation and
loading would make the loader pick a different folder. O6 handles this with a
concurrency guard on the pipeline.

**Best practices**

1. Name batch folders with a sortable UTC timestamp (`yyyyMMddHHmmss`), so
   "latest" is a simple and reliable maximum.
2. Keep the default convenient (latest) and the override explicit (a folder
   name); fail on an unknown folder instead of falling back silently.
3. Check the parameter cell marker in the source file, not only in the UI.
4. Do not freeze a `%%configure` cell. A frozen cell is skipped at run time.
   A notebook that relies on `%%configure` for its default Lakehouse then has
   no Lakehouse, and its first `Files/...` access fails.
5. Compare the live definition with the repository copy before uploading,
   and upload only the intended change.

**Historical verification run:** the generator created folder `20261118072024`. The
loader loaded exactly that batch. All five Landing tables show
`meta_batch_timestamp = 2026-11-18 07:20:24` with the same load timestamp and
the expected counts (102, 194, 102, 102, 4,840).

**Finding for the next steps:** the Lakehouse SQL analytics endpoint exposed
the new Delta version only some time after the loader finished. dbt reads
Landing through that endpoint, so a dbt step started immediately after the
loader can snapshot the previous batch. The pipeline must refresh the SQL
endpoint metadata before dbt runs (O3/O4).

**Acceptance check:** the generator only writes files; the loader with an
empty `p_batch_folder` loads the newest folder, with a folder name loads that
folder, and with an unknown folder fails before writing anything.

### Iteration 63 (O3). One pipeline per layer, a config-driven Landing load and a master

**Goal:** replace the single `pl_master_orchestration` sketched in O1 with one
pipeline per layer, plus a master that only chains them:

**Reason and need:** independently tested layer children support targeted
reruns, while a success-only master prevents downstream work on a failed load.

**When and why used:** use the Landing definitions during L2; create the
master here only after raw and Landing children pass independently. Add the
DW invocation only after O4's runner and child have passed their own test.

> **[REFERENCE ONLY]**
```text
pl_Master_Core
  Generate Data  --on success-->  Load Delta  --on success-->  DW create and test
  (pl_Landing_Raw_Core)            (pl_Landing_Delta_Core)      (pl_Create_DW_Core; added in O4)
```

The workspace master initially had the first two activities. O4 adds the DW
child pipeline after Landing succeeds. That historical run did not include
semantic-model refresh; the current repository export does, subject to the
binding and execution checks described below.

**Why:**

- One pipeline per layer means each layer can be run on its own. After a
  failure, only the failed layer is rerun (for example Landing without
  generating new files), and monitoring shows which layer broke.
- The master holds no logic, only the order and the on-success dependencies.
- The Landing load is metadata-driven: a new source is one row in
  `Files/config/load_config.csv`, not a pipeline change.

The repository copies are in `fabric-artifacts/030_Pipelines/`, organized by
flow and job type (`pipeline-content.json` and `.platform`).

#### The config file

`Files/config/load_config.csv` in `lh_oyster_path` (CSV, as the source
document's `load_config` but in CSV form):

> **[REFERENCE ONLY]**
```text
source_object_name,is_active,is_active_delta,type
Account,1,1,csv
Customer,1,1,csv
CustomerAdress,1,1,csv
DebitCard,1,1,csv
Transaction_Ledger,1,1,csv
```

`CustomerAdress` keeps the source's spelling, because it is the file prefix.
A Lookup returns every CSV value as a string, so the pipeline compares with
`'1'`, not `1`. The CSV loader derives the target as
`dbo.ld_oys_<lowercase source_object_name>`, including
`CustomerAdress` -> `dbo.ld_oys_customeradress`. It does not validate business
keys or required columns. The old `dbo.ld_oys_customeraddress` table is not
renamed or deleted; load the new table before running dbt against it.

#### Step 1: `pl_Landing_Raw_Core`

**Goal:** reuse the saved generator in an independently runnable raw child.

**Reason and need:** generation must be testable without loading or building
data, and its change-simulation input must not be hidden in notebook defaults.

**When and why used:** use the existing raw child pipeline; verify or adapt it
here rather than creating a duplicate just to match its name.

A single notebook activity that runs `nb_generate_deterministic_sample_data`.
The pipeline parameter `p_simulate_changes` (int, default `0`) is passed to
the notebook parameter of the same name.

**Raw child expression:** in the generator Notebook activity's Base
parameters, set `p_simulate_changes` to type **Int** and dynamic value
`@pipeline().parameters.p_simulate_changes`. It passes `0` for the baseline
or `1` for the controlled changes; the expression passes the value without
converting it to text. This mapping is present in the
[raw pipeline definition](../../fabric-artifacts/030_Pipelines/040_Jobs/010_Landing_Raw/pl_jb_landing_raw.DataPipeline/pipeline-content.json).
The optional `customer_count` to `CUSTOMER_COUNT` mapping is a separate
teaching improvement, not a parameter already exposed by this export.

#### Step 2: `pl_Landing_Delta_Core`

**Goal:** resolve one delivery and load enabled entities through tested routing.

**Reason and need:** configuration controls the load inventory, while a shared
resolver prevents separate entity calls from selecting different latest folders.

**When and why used:** develop the activities incrementally in L1-L2; the
definitions and snippets below are their detailed reference and master prerequisite.

> **[REFERENCE ONLY]**
```text
Set v_load_date
 -> nb_resolve_landing_batch (resolve once; return batch folder via notebookutils.notebook.exit)
 -> lkp_GetLoadConfig (Lookup, load_config.csv, firstRowOnly = false)
 -> Filter - active tables (is_active = '1' and is_active_delta = '1')
 -> forEach_FileLoader (parallel; batchCount = 2)
      sw_FileType on toLower(trim(item().type))
        csv     -> nb_csv_load_source_to_ld (p_batch_folder, p_root_path, p_in_table_name = item().source_object_name)
        json    -> nb_json_load_source_to_ld (p_batch_folder, p_root_path, p_in_table_name = item().source_object_name)
        default -> Fail: UNSUPPORTED_SOURCE_TYPE
```

Parameters: `p_batch_folder` (string, default empty = latest) and
`p_root_folder` (default `landing/oyster`, relative to `Files`).
Variable: `v_load_date`.

In the repository pipeline `pl_jb_landing_delta`, `nb_resolve_landing_batch`
replaces the native batch-resolution activities. It receives
`p_root_path = Files/<p_root_folder>` and `p_batch_folder`, lists the
14-digit batch directories using the same rules as the CSV loader, and returns
the requested folder or the lexicographically latest folder. A missing batch
raises `FileNotFoundError` before any loader runs (`NO_BATCH_FOLDER` in the
message when no batch directories exist). The selected name is also checked
as a `yyyyMMddHHmmss` timestamp. Both loader branches receive the same exit
value, even if a newer batch arrives during the run. The CSV loader also
receives the same `p_root_path`; its standalone latest-batch behavior is unchanged.
The resolver uses a Spark notebook session, so it can add session startup time.

Each CSV invocation verifies only the table it wrote. Do not put an
all-table check inside the ForEach; run the optional full-batch check above
only after all required iterations have succeeded.

Run the resolver and pipeline-wiring tests locally from the repository root
(NotebookUtils file listings are mocked; no Fabric writes):

> **[REFERENCE ONLY]**
```powershell
python -B -m unittest discover -s .\fabric-artifacts\tests -p test_landing_batch.py -v
```

The key expressions (the complete field-by-field mapping, including Filter,
ForEach, Switch, and Fail, is in the
[Landing expression reference](#landing-pipeline-expression-reference)):

> **[REFERENCE ONLY]**
```text
v_load_date        @convertFromUtc(utcNow(), 'Central Europe Standard Time', 'yyyy-MM-dd HH:mm:ss')
resolver input     @coalesce(pipeline().parameters.p_batch_folder, '')
loader batch       @activity('nb_resolve_landing_batch').output.result.exitValue
loader/resolver root @concat('Files/', pipeline().parameters.p_root_folder)
active tables      @and(equals(item().is_active, '1'), equals(item().is_active_delta, '1'))
```

The Lakehouse is referenced inline in the Lookup activity
(`linkedService` of type `Lakehouse` with `workspaceId`, `artifactId` and
`rootFolder: Files`), so no separate connection is needed inside the same
workspace:

> **[REFERENCE ONLY]**
```json
"linkedService": {
  "name": "lh_oyster_path",
  "properties": {
    "type": "Lakehouse",
    "typeProperties": {
      "workspaceId": "5e32bf37-c2be-4676-94c7-97213238ed30",
      "artifactId": "f27d086e-be7b-4e40-8e62-ea4d210b4538",
      "rootFolder": "Files"
    }
  }
}
```

The csv branch, the notebook activity inside the ForEach:

> **[REFERENCE ONLY]**
```json
{
  "name": "nb_csv_load_source_to_ld",
  "type": "TridentNotebook",
  "policy": { "timeout": "0.01:00:00", "retry": 0 },
  "typeProperties": {
    "notebookId": "730f3dc7-e69c-4c3f-af0b-cfb20ffc4433",
    "workspaceId": "5e32bf37-c2be-4676-94c7-97213238ed30",
    "parameters": {
      "p_root_path":    { "value": { "value": "@concat('Files/', pipeline().parameters.p_root_folder)", "type": "Expression" }, "type": "string" },
      "p_batch_folder": { "value": { "value": "@activity('nb_resolve_landing_batch').output.result.exitValue", "type": "Expression" }, "type": "string" },
      "p_in_table_name": { "value": { "value": "@item().source_object_name", "type": "Expression" }, "type": "string" }
    }
  }
}
```

#### Step 3: `pl_Master_Core`

**Goal:** create a control-only master from independently accepted children.

**Reason and need:** success dependencies and completion waits ensure that
the next layer never treats a submitted or failed child as completed input.

**When and why used:** after raw and Landing acceptance, create the first two
calls and test their chain; extend it with the DW child only after O4 passes.

1. Create or open the intended master Data pipeline and verify its item identity.
2. Add `Generate Data` as Execute Pipeline, select the accepted raw child,
  map `p_simulate_changes`, and enable `waitOnCompletion`.
3. Add `Load Delta` referencing the accepted Landing child, with an on-success
  dependency on generation and `waitOnCompletion`. Map the normal-run empty
  batch input; serialize producers while relying on latest-batch selection.
4. Save and test the two-child chain. Verify the delivery and all Landing
  tables before adding the DW child in O4.

Three child activities are chained on success: `Generate Data`, `Load Delta`,
and `DW create and test`. The first two are Execute Pipeline activities (shown
as "Invoke pipeline (Legacy)" in the UI), both with `waitOnCompletion: true`.
`referenceName` is the child pipeline's item id. `p_simulate_changes` is
passed to the generator; `p_batch_folder` is passed empty to Landing, so a
normal run loads the batch that was just generated. The DW child receives the
secure `p_ado_token` parameter. Semantic-model refresh was a planned
follow-up at the time of this historical run.

**Master inputs: distinguish expressions from literals.** The preceding
flow describes the historical tutorial run. The current checked-in
[master definition](../../fabric-artifacts/030_Pipelines/020_Flows/e316df99-b1e8-b45a-430b-9968433f6858.DataPipeline/pipeline-content.json)
uses `InvokePipeline` activities and contains the following child inputs:

| Master activity | Child parameter | Current exported value | Interpretation |
|---|---|---|---|
| `Generate Data` | `p_simulate_changes` | `0` | Literal integer; it does not currently read the master's parameter |
| `Load Delta` | `p_batch_folder` | Empty string | Literal string; the child resolver selects latest |
| `Load Delta` | `p_root_folder` | `landing/oyster` | Literal Files-relative root |
| `DW create ans test` | `p_ado_token` | `@pipeline().parameters.p_ado_token` | Dynamic credential mapping from the master's SecureString input |
| `DW create ans test` | `p_branch` | `main` | Literal branch name |
| `DW create ans test` | `p_dbt_target` | `dev` | Literal dbt target |
| `DW create ans test` | `p_dbt_command` | `build` | Literal command |
| `DW create ans test` | `p_dbt_args` | Empty string | Literal extra arguments |

To make the master's `p_simulate_changes` input effective as described in
the tutorial, change the `Generate Data` child parameter from literal `0`
to dynamic expression `@pipeline().parameters.p_simulate_changes` in your
learning pipeline, then verify the resolved value. This is a documented
wiring change, not a change applied to the repository pipeline here.

The export spells the DW activity `DW create ans test`; its semantic-refresh
dependency uses that exact name. It also includes `Refresh semantic model`
and marks `Generate Data` inactive with `onInactiveMarkAs: Succeeded`.
These differ from the recorded O3/O4 run: verify activity state, destination,
and connection before treating the export as an end-to-end generation test.
Success dependencies (`Succeeded`) and `waitOnCompletion: true` are settings,
not dynamic expressions. The refresh's model and connection IDs are also
literal bindings; there is no refresh expression to paste into the editor.

Keep `p_ado_token` a SecureString at both pipeline boundaries and mark
credential-bearing activity input secure. The DW child's notebook already
has `secureInput: true`; the exported master's DW invocation currently has
`secureInput: false`, so enable it before supplying a real credential. Never
replace the parameter expression with an actual token in the definition.

#### Decision points

| Decision | Options | Choice and reason |
|---|---|---|
| Pipeline layout | One master with all activities, or one pipeline per layer with a master | **Per layer:** layers can be rerun alone; failures are localised |
| Loader in the ForEach | Reuse `nb_csv_load_source_to_ld` with the source name, or write a new per-table notebook | **Reuse:** one code base and the same `meta_*` columns |
| Who picks "latest" | Each loader call on its own, or once in the pipeline | **Once in the pipeline:** every entity gets the same folder, even if a new folder appears during the run |
| How "latest" is found | A small notebook, or Get Metadata + ForEach + If | **One resolver notebook:** replaces the native activity chain and returns one batch to both loader branches; requires a Spark session |
| ForEach mode | Sequential or parallel (`batchCount`) | **Parallel:** the current export uses `batchCount: 2`; the earlier tutorial starts sequentially |
| File type routing | CSV only, or Switch on `type` | **Switch:** `csv` and `json` loaders; any other value fails the run |
| `v_load_date` | Batch folder name, or run time | **Run time in Budapest local time:** identifies the run in monitoring and later in notifications (O5) |
| Child call | Execute Pipeline (legacy) or the new Invoke pipeline | **Execute Pipeline:** same workspace, no connection needed; the new activity needs a connection but can call across workspaces |

**Legacy support clarification:** “Legacy” identifies the older activity; it does
not by itself mean that the activity is unsupported. Microsoft currently
documents both activities. The legacy activity can invoke Fabric pipelines in
the same workspace and monitors the parent pipeline. The new Invoke pipeline
activity can also invoke pipelines across Fabric workspaces (and ADF or
Synapse), and supports monitoring the child pipeline; it requires a Connection
object. Since this master and its child pipelines are in the same workspace,
the legacy activity remains a supported fit for this design. See Microsoft's
[Invoke pipeline activity documentation](https://learn.microsoft.com/en-us/fabric/data-factory/invoke-pipeline-activity)
for current capabilities.

**Trade-off of per-entity loader calls:** an error in
the fourth entity can leave earlier tables already on the new batch. This
is acceptable because every iteration gets the same batch folder, so one rerun
of `pl_Landing_Delta_Core` (with the same `p_batch_folder` if needed) restores
a consistent state, and the dbt step only starts when the whole Landing
pipeline succeeded.

**Best practices**

1. Keep layer pipelines independently runnable; the master only orders them.
2. Use on-success dependencies and `waitOnCompletion: true` in the master, so
   the next layer never reads a half-loaded previous layer.
3. Resolve the batch once per run and pass it to every activity.
4. Fail loudly: no batch folder and an unknown `type` both stop the run with
   a clear error code, instead of loading nothing or the wrong thing.
5. Normalise config values (`toLower(trim(...))`) and remember that Lookup
   returns CSV values as strings.
6. Set explicit activity timeouts (1 hour per notebook, 10 minutes for
   metadata activities) instead of the 12-hour default.
7. Keep retries at 0 until retry behaviour is designed (O5).
8. Store each pipeline in Git with a unique `logicalId` in `.platform`.

**Historical verification run:** `pl_Master_Core` ran with default parameters and
completed in about 23.5 minutes. Generate Data created folder
`20261118093359`. Load Delta resolved the latest batch from four folders to
`20261118093359`. The Lookup returned five config rows, all five passed the
filter, and the csv branch loaded each entity. All five Landing tables show
`meta_batch_timestamp = 2026-11-18 09:33:59` with the expected counts (102,
102, 194, 102, 4,840).

Two observations follow from the per-entity design:

- `meta_load_timestamp` now differs per table (09:38 to 09:52), because each
  table is loaded by its own notebook run. `meta_batch_timestamp` is the
  column that ties a consistent load together.
- In that run, each notebook activity started its own Spark session, about
  3.5 minutes per entity, so Landing took about 18 minutes for five small files.
  The current export uses a parallel ForEach with `batchCount: 2` and a shared
  session tag; these historical timings do not establish its current runtime.

**Acceptance check:** each layer pipeline runs on its own and from the master;
all Landing tables carry the same, newest `meta_batch_timestamp`; a config row
with an unknown `type` fails the run.

### Iteration 64 (O4). Run dbt from Fabric and verify the master step

**Goal:** add a dedicated dbt pipeline step, run it from the Fabric UI with
the developer's identity, and verify both the dbt results and the persisted
run artefacts.

**Reason and need:** the Landing pipeline and dbt build have separate responsibilities.
Keeping dbt in its own pipeline makes it independently runnable and lets the
master wait for a successful Warehouse build before a later semantic-model
refresh.

**When and why used:** after the full manual build and O1 identity decisions,
create and test the dbt notebook, then its child, then the master invocation.
This is the point where the previously developed SQL transformations become
an operational Warehouse step, not a new transformation implementation.

#### Step O4a. Save and test the dbt runner notebook

**Goal:** make `nb_run_dbt` a saved runner with observable outputs and failures.

**Reason and need:** the child needs an executable item that installs pinned
tools, retrieves the project, refreshes endpoint metadata, and propagates dbt failure.

**When and why used:** before creating the DW activity, import or verify the
existing notebook and its parameters. Use the intended development resources
and approved credential entry path; never put a token into exported source.

Verify its configuration against O1, run it against the accepted development
input, and inspect the recorded commit, identity, target, and dbt results.
Only a successful intended build is acceptance for wrapping it in a child.

#### Step O4b. Create and accept the DW child pipeline

**Goal:** expose the tested runner as an independently runnable DW layer.

**Reason and need:** failures should permit a DW-only rerun without regenerating
or reloading raw data; the pipeline must fail when the notebook reports failure.

**When and why used:** after O4a passes, create or open the intended DW pipeline
(`pl_jb_create_dw` in the repository; `pl_Create_DW_Core` in the recorded run).
Add one Notebook activity referencing `nb_run_dbt`, expose the parameters below,
map their names exactly, mark credential-bearing input secure, and keep retries
at zero. Save, run manually, and inspect persisted artifacts before master wiring.

**DW child expressions:** in `nb_run_dbt` **Settings > Base parameters**, use
the exact dynamic mappings below from the
[DW pipeline definition](../../fabric-artifacts/030_Pipelines/040_Jobs/pl_jb_create_dw.DataPipeline/pipeline-content.json).
The right-hand side reads the child pipeline's inputs, not the master's
inputs directly; the master must first pass its values into the child.

| Notebook base parameter | Notebook parameter type | Exact expression | Child pipeline input/default |
|---|---|---|---|
| `p_ado_token` | String | `@pipeline().parameters.p_ado_token` | SecureString input supplied securely at execution time |
| `p_branch` | String | `@pipeline().parameters.p_branch` | String, `main` |
| `p_dbt_target` | String | `@pipeline().parameters.p_dbt_target` | String, `dev` |
| `p_dbt_command` | String | `@pipeline().parameters.p_dbt_command` | String, `build` |
| `p_dbt_args` | String | `@pipeline().parameters.p_dbt_args` | String, empty default |

The notebook parameter type for the token is String in the export; secrecy
depends on SecureString pipeline inputs and the activity's secure-input
policy, not on inventing a SecureString notebook base-parameter type.
Verify non-secret resolved inputs in monitoring and the persisted run
artifacts; never print or reveal the resolved token while checking mappings.

#### Step O4c. Add the accepted DW child to the master

**Goal:** run Warehouse creation and tests only after complete Landing success.

**Reason and need:** a successful load is not a successful model build; the
master must await the DW child's outcome before any later reporting refresh.

**When and why used:** after O4b passes, add `DW create and test` to the master
with an on-success dependency on `Load Delta`, wait for completion, and pass
the secure credential input. Test the three-child chain and retain its run evidence.

**Implemented flow:**

> **[REFERENCE ONLY]**
```text
pl_Master_Core
  1. Generate Data
  2. Load Delta
  3. DW create and test --> pl_Create_DW_Core --> nb_run_dbt
```

`pl_Create_DW_Core` exposes `p_ado_token` as a `SecureString`, plus the
`p_branch`, `p_dbt_target`, `p_dbt_command`, and `p_dbt_args` parameters. The
notebook's defaults are `main`, `dev`, `build`, and an empty argument string.
The notebook activity marks its input secure. For this development test, the
developer started `pl_Create_DW_Core` manually in Fabric and supplied a
short-lived Azure DevOps PAT with only *Code: Read* permission.

The Python notebook installs the pinned dbt versions in an isolated temporary
environment, shallow-clones the requested branch, refreshes the Lakehouse SQL
endpoint metadata, and runs dbt with the executing identity's SQL token. It
copies `run_info.json`, `run_results.json`, and `dbt.log` to
`Files/dbt_runs/<run_id>_<command>/`; a failed dbt command raises an exception
so the pipeline also fails.

**Verified run:**

| Check | Result |
|---|---|
| Pipeline | `pl_Create_DW_Core` completed successfully in about 5 minutes 17 seconds |
| Source | `main` at commit `f1c56440640467c05e8ff0546693cde6d286536d` |
| Identity and target | Developer identity recorded in the run artefact, target `dev` |
| Dependency constraints | `dbt-fabric==1.11.1`, `dbt-core<1.12` |
| dbt result | 233/233 nodes completed successfully: 25 successful models/snapshots and 208 passing tests; dbt elapsed time was about 109 seconds |
| Artefacts | `Files/dbt_runs/20261118132120_build/` contains the run metadata, results, and log |

The Landing batch was newer than the existing Bronze snapshot data, but its
business values were identical. The generator ran with
`p_simulate_changes = 0`, so the `check` snapshots correctly created no new
versions. Bronze and Gold therefore still show the previous business-data
batch timestamp, `2026-11-17 08:00:03`; this is expected, not a failed load.
For a visible history change, run the generator with
`p_simulate_changes = 1`, then run the master and verify that the changed
snapshot rows have new validity intervals.

**Decision point: obtain source code at run time or deploy an artefact**

| Option | Best fit | Trade-off |
|---|---|---|
| Clone Azure DevOps during the notebook run (chosen for this exercise) | Simple manual development run | Needs an Azure DevOps credential each time; branch content can change between runs |
| Deploy an approved dbt project version to OneLake | Repeatable release and no repository credential in the Fabric run | Requires a deployment step and explicit release/commit metadata |

For CI/CD, prefer deploying a reviewed, immutable project version and recording
its commit in the release metadata. Avoid relying on a moving branch for
production runs. The current development approach uses a PAT because the
developer's Fabric tenant token was not accepted by the Azure DevOps
organisation; production should use a technical identity and a supported
secret/credential mechanism rather than a personal PAT.

**Best practices**

1. Keep the dbt execution in a child pipeline and make the master wait for it
   to succeed.
2. Pass secrets as SecureString parameters, mark notebook inputs secure, and
   never print credentials. Use Key Vault or a non-personal identity for
   production.
3. Record the exact source commit, target, tool versions, execution identity,
   and results for each run.
4. Keep dbt and adapter versions pinned, and keep Warehouse DDL concurrency
   controlled with `threads: 1`.
5. Distinguish a successful no-change snapshot run from a failed ingestion:
   unchanged values should not create new snapshot versions.
6. Revoke a short-lived development PAT after the test.

**Acceptance check:** `pl_Create_DW_Core` succeeds when manually run in
Fabric; its artefacts identify the commit and executing identity; and the
master invokes it only after Landing succeeds.

## Part XII. CI/CD with Azure DevOps and Fabric

**Status:** implementation guide, not a record of enabled branch policies or
deployed UAT/Production stages. Start in the
[Oyster Azure Repos repository](https://dev.azure.com/pulze-azure-devops/Oyster/_git/Oyster)
(`pulze-azure-devops` organization, `Oyster` project, `Oyster` repository).
Azure Repos is the source of truth for approved definitions. Azure Pipelines
validates code; Fabric Git integration syncs definitions into Development;
Fabric deployment pipelines promote approved items to other workspaces.
None of those actions is the same as running a Fabric data pipeline.

For the one-time export from a populated workspace to an empty branch, see
[After L1](#after-l1-export-the-landing-delta-pipeline-to-an-empty-azure-repos-branch).
The workflow below starts from the approved `main` branch instead.

> **[REFERENCE ONLY]**
```text
main -> feature/* -> PR to main (review + CI) -> squash merge
     -> Fabric Development: Update from Git -> deploy to Test/UAT
     -> isolated build + reporting smoke test -> approve -> deploy to Production
```

### 1. Create a short-lived feature branch and make a focused change

**Goal:** isolate one reviewable change from the approved main branch.

**Reason and need:** source and Fabric definitions need a traceable diff;
shared-workspace edits or generated files can otherwise obscure ownership.

**When and why used:** before modifying an established project, use a feature
branch; after tutorial acceptance, apply this workflow to every subsequent change.

| What to click | Expected result | Why |
|---|---|---|
| In Oyster, **Repos > Branches > New branch**. Set **Name** to e.g. `feature/123-ledger-check`, **Based on** to `main`, and select **Create**. Use `fix/*` for a correction. | The new branch starts from current `main`; unrelated work stays out of it. | A short-lived branch makes the change easier to review and reduces merge conflicts. |
| In VS Code, fetch and switch to the new branch. After editing, open **Source Control**, stage only the intended files, then **Commit** and **Push** to the Oyster remote. | The branch in Azure Repos contains the dbt models, tests, and any related documentation or Fabric definitions, with no secrets or generated `target/` and `logs/` files. | Reviewers need the complete change, but neither credentials nor local outputs belong in Git. |
| For changes authored in Fabric, use an isolated feature workspace. In **Workspace settings > Git integration**, connect it to Azure DevOps, repo `Oyster`, the feature branch, and the same Fabric artifact folder as Development. In that workspace, open **Source control > Changes**, select the intended items and click **Commit** (or **Commit to Git**). | The definition changes and required dependencies appear on the feature branch, not directly on `main`. Review the exported diff, including `.platform` identity and item references. | A shared workspace must not push around `main` protections. Use one authoring path per item to avoid simultaneous edits in Git and Fabric. |

If Git already contains the authoritative definitions, initialize the feature
workspace from Git, not by exporting an unrelated workspace over the branch.
For pure dbt or documentation changes, there is no need to create a feature
workspace.

### 2. Protect `main` and add automatic PR validation

**Goal:** enforce independent review and an unprivileged parsing gate.

**Reason and need:** local habits cannot prevent direct pushes or stale
validation; server policies must protect the branch used for deployment.

**When and why used:** during team-workflow bootstrap, test the CI job before
making it required and keep write-capable deployment credentials out of PR checks.

#### Protect `main` against direct pushes

**Goal:** require reviewed PR completion without contributor bypass permissions.

**Reason and need:** a policy is ineffective for identities that can bypass
it; branch protection must still allow contributors to complete approved PRs.

**When and why used:** before adopting `main` as the release source, configure
and verify permissions for developers, CI, and Fabric authoring identities.

In the [Oyster Azure Repos repository](https://dev.azure.com/pulze-azure-devops/Oyster/_git/Oyster),
use a Project Administrator account or an account with **Edit policies**.
Changing branch permissions also requires **Manage permissions**.

| What to click | Expected result | Why |
|---|---|---|
| **Repos > Branches > `main` > More options (...) > Branch policies**. Enable **Require a minimum number of reviewers**, set it to `1`, leave **Allow requestors to approve their own changes** off, and reset approval votes on new changes. | A required policy blocks direct pushes for identities without bypass permission. A PR needs an independent approval. This works even before `Oyster CI` is configured. | Protection is enforced by Azure Repos, not by a developer's local Git settings. |
| On the same page, set **Check for comment resolution** to **Required**. Under **Limit merge types**, allow **Squash merge** only. | Unresolved comments block completion, and one merged PR produces one commit. | The review covers the change that lands, and the resulting commit is easier to trace and revert. |
| Return to **Repos > Branches > `main` > More options (...) > Branch security**. Check **Bypass policies when pushing**, **Bypass policies when completing pull requests**, and **Force push**. Verify that contributors and CI/Fabric identities do not have these permissions, including through inherited or group grants. Keep **Contribute** for users who must complete approved PRs. | Direct pushes cannot skip review, and approved PRs can still be completed. | A required policy does not stop an identity with bypass permission. Removing **Contribute** instead can also prevent normal PR completion. |

Developers can still create local commits and push to their feature branches;
the server rejects a direct push to `main`. The same restriction applies to
**Commit to Git** from a Fabric workspace connected to `main` when the
identity has no bypass permission. Commit Fabric edits from a feature
workspace and open a PR; in the Development workspace connected to `main`,
use **Update from Git** after the merge.

See [Azure Repos branch permissions](https://learn.microsoft.com/en-us/azure/devops/repos/git/branch-permissions?view=azure-devops).

#### Bootstrap the automatic PR check

**Goal:** create, run, and register the dbt parse job as required validation.

**Reason and need:** a build policy needs an existing usable pipeline;
unprivileged parsing catches project errors without granting Warehouse writes.

**When and why used:** on a setup branch after review policy configuration,
prove success and deliberate failure before relying on automatic merge blocking.

On a setup branch, add `azure-pipelines-ci.yml` at the Oyster repository root.
Use **Repos > Files** to check that the YAML is on the intended branch.
This starter job parses the dbt project without connecting to a Warehouse.
Use the same dbt versions as the runner notebook; update the two together.

> **[REFERENCE ONLY]**
```yaml
trigger:
  branches:
    include:
      - main

pool:
  vmImage: windows-latest

steps:
  - task: UsePythonVersion@0
    inputs:
      versionSpec: '3.11'
  - powershell: |
      python -m pip install "dbt-fabric==1.11.1" "dbt-core<1.12"
      if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
      dbt parse --profiles-dir . --target dev
      exit $LASTEXITCODE
    workingDirectory: '$(Build.SourcesDirectory)/dbt_oyster_path'
    displayName: Parse the dbt project without a Warehouse connection
```

| What to click | Expected result | Why |
|---|---|---|
| In the Oyster project, **Pipelines > Pipelines > New pipeline > Azure Repos Git > Oyster > Existing Azure Pipelines YAML file**. Select the setup branch and `/azure-pipelines-ci.yml`, then **Continue > Run**. Rename the pipeline to `Oyster CI` from its **More actions** menu. | The first run passes on the setup branch. After the setup PR is merged, confirm the pipeline can load this YAML from `main`. If a build policy already exists, use the normal review and validation process; do not bypass it. | A branch policy needs an existing pipeline. Running it once proves the agent can install the pinned packages and load the project before the check becomes required. |
| Open **Repos > Branches > `main` > More options (...) > Branch policies > Build validation > +**. Select `Oyster CI`, set **Trigger** to **Automatic**, **Policy requirement** to **Required**, and **Build expiration** to **Immediately when `main` is updated**, then **Save**. Leave the path filter empty initially. | Azure Repos queues validation of the proposed merge and blocks completion on failure or stale results. | Azure Repos Git uses a target-branch **Build validation** policy for PRs, not a YAML `pr:` trigger. The YAML `trigger` above is for builds after changes land on `main`. |

With a disposable, ready-for-review test PR, confirm that a broken dbt reference
produces a failed validation and blocks completion. Push a fix and confirm
the new validation passes. `dbt parse` catches project/configuration and
dependency errors, not SQL execution or data-quality failures. Keep this
unprivileged job separate from jobs that can write to Fabric.

### 3. Open, review and merge the pull request

**Goal:** produce an independently approved and CI-validated release candidate.

**Reason and need:** approval must cover the current diff and passing merge
validation; the resulting commit identifies exactly what may be promoted.

**When and why used:** after focused edits and local checks, open the PR,
resolve review feedback, and record the merged SHA before workspace synchronization.

1. **Click:** **Repos > Pull requests > New pull request**. Verify source
   `feature/...` (or `fix/...`) and target `main`. Add a reviewer, link the work
   item if applicable, and select **Create**.
   **Expect:** the description says what changed, why, how it was tested,
   which Fabric items or data contracts are affected, and how to roll back.
   **Why:** the PR is the audit trail for the proposed change.
2. **Click:** in the PR, open **Files** and **Overview**; inspect changes,
   reviewer votes, and the `Oyster CI` run. Fix failures on the same branch
   and push again. **Expect:** no unresolved blocking comments, at least one
   independent approval, and a passing required build for the current PR.
   **Why:** a green run from an earlier revision does not validate new changes.
3. **Click:** **Complete > Squash commit** and select **Delete source branch**
   when it is no longer needed. **Expect:** the PR is **Completed** and its
   merge commit is visible on `main`. Record that commit SHA as the release
   candidate. **Why:** deployments and audit records must identify the exact
   revision, not just a branch name that can move.

### 4. Sync Development, then deploy and test in UAT

**Goal:** sync the approved candidate and validate its stage-specific bindings.

**Reason and need:** Git merge and definition deployment do not run data
builds or guarantee correct destination IDs, credentials, and sources.

**When and why used:** after recording the approved SHA, promote to an isolated
Test workspace and run data/report smoke checks before requesting production approval.

| What to click | Expected result | Why |
|---|---|---|
| In Fabric Development (`ws-oyster-path`), check **Workspace settings > Git integration** for Oyster, `main`, and the intended folder. Open **Source control > Updates**, review the incoming changes and select **Update all** only if they match the candidate. | The workspace shows the approved commit as synced. If it has local changes, conflicts, or newer unapproved changes, stop and resolve them before promotion. | A merge alone does not update a workspace. Do not overwrite someone else's work or silently promote a newer revision. |
| For the initial ALM setup, open **Workspaces > Deployment pipelines > Create pipeline** (or **+ New pipeline**). Use **Development**, **Test** (UAT), and **Production**; assign a separate capacity-backed workspace to each stage with **Assign a workspace**. | The stages point to distinct workspaces with the required permissions. Test and Production are not also updated directly from the same Git branch in this workflow. | One promotion path per environment prevents concurrent writers and accidental production tests. |
| Select **Test** as the target and use **Compare** / **Compare stages**. Select the approved items and missing dependencies; choose **Deploy** (in the original UI, select the source items and choose **Deploy** to Test). | The deployment history lists the expected items. In Test, verify the Warehouse, Lakehouse SQL endpoint, log Lakehouse, notebook references, Power BI connection, and semantic model target. | Deployment copies definitions, not table data. Do not assume that hard-coded IDs, credentials, or data sources rebind automatically. |
| After the destination checks, open the master data pipeline `pl_Master_Core` **in Test** and select **Run** with the approved test configuration. Open **Monitoring hub** (or the pipeline's run history), select the run and inspect each activity. | Landing completes, `nb_run_dbt` refreshes the Test Lakehouse SQL endpoint before `dbt build`, dbt models and tests pass, and the Test semantic model refresh succeeds only after the DW step once the exported refresh activity is correctly bound and verified in Test. Check `Files/dbt_runs/.../run_info.json` and `run_results.json` in the Test Lakehouse; confirm the commit, target and results. Then open the Test report and check a known KPI against the test data. | This verifies deployed bindings, real SQL, data quality and the reporting hand-off, none of which the parse job can prove. |

**Required before enabling UAT/Prod runs:** provide stage-specific source and
Warehouse targets, credentials, and item/connection IDs. The current runner
and pipelines have development defaults; in particular, `p_branch` defaults
to `main`, `p_dbt_target` to `dev`, and the runner has default Lakehouse and
SQL endpoint IDs. A target called `prod` is not proof of isolation: the
current profile has development fallbacks. Make these bindings explicit and
verify them before running. For a reproducible release, update the runner to
accept and verify an immutable commit SHA, or use a protected, immutable
release tag via the branch/tag clone parameter. Expose that input through the
master and the DW child. Do not treat a moving `main` checkout as a release
pin. The current master also generates sample data: **do not run it
unchanged in Production**. Set up the approved production ingestion path
and keep deployment credentials out of Git and PR-variable contexts.

### 5. Approve Production, verify the release, and automate in stages

**Goal:** promote only the UAT-tested version and verify production outcomes.

**Reason and need:** approval must refer to immutable evidence; definition
rollback cannot undo table writes, and manual deployment paths need separate controls.

**When and why used:** only after UAT and production bindings are approved,
release through the governed path; automate it after manual recovery and checks work.

1. **Click:** in the Fabric deployment pipeline, open **Test** and its
   deployment history. Review the UAT run and record release SHA, run ID,
   test evidence, expected environment bindings and recovery plan in the
   release work item. After the designated approver signs off, compare Test
   with **Production**, select the approved items and click **Deploy**.
   **Expect:** exactly the UAT-verified candidate is promoted. If the Test
   workspace changed after validation, repeat the checks. **Why:** approval
   applies to that version, not to whatever is currently in Test.
2. **Click:** in the Production workspace, check item settings and bindings;
   run only the approved production load/build flow, then verify its run and
   the semantic refresh in **Monitoring hub**. **Expect:** the recorded SHA
   matches, expected outputs are present, and no refresh follows a failed
   DW build. **Why:** deployment success does not prove that the data run
   succeeded. On failure, stop promotion or further runs. Revert the PR
   through a new reviewed PR and redeploy the corrected definitions if
   needed; restore or repair data separately because a code revert does not
   undo table writes or snapshot history.
3. **Automate after the manual route is proven:** in Oyster, open
   **Pipelines > Environments > New environment** for `oyster-uat` and
   `oyster-prod`. On `oyster-prod`, use **Approvals and checks > + >
   Approvals** to require a designated approver and prevent self-approval.
   Bind the CD YAML's `deployment` jobs to those environments. After a
   successful `main` CI run, the CD pipeline should deploy the pinned
   candidate, wait for the Fabric operation to finish, run the isolated
   Test build and smoke checks, and stop on failure before requesting
   Production approval. Use a least-privilege technical identity and
   serialize releases per target. **Expect:** an unapproved or failed run
   never reaches Prod; the Azure DevOps run retains the commit, Fabric
   run/deployment IDs, and test evidence. **Why:** environment checks are
   enforced outside the YAML edited in a PR. They do not gate deployments
   initiated manually in the Fabric portal; restrict that path separately.

References: Microsoft Learn on
[Azure Repos branch policies](https://learn.microsoft.com/en-us/azure/devops/repos/git/branch-policies?view=azure-devops),
[Azure Repos build triggers](https://learn.microsoft.com/en-us/azure/devops/pipelines/repos/azure-repos-git?view=azure-devops),
[Fabric Git integration](https://learn.microsoft.com/en-us/fabric/cicd/git-integration/git-get-started),
[Fabric stage deployment](https://learn.microsoft.com/en-us/fabric/cicd/deployment-pipelines/deploy-content),
and [Azure Pipelines approvals and checks](https://learn.microsoft.com/en-us/azure/devops/pipelines/process/approvals?view=azure-devops).

## What we deliberately have not implemented

- Additional facts (for example balances), remaining business rules, and
  business approval of Gold tier thresholds/transition policy.
- Production Silver and Gold builds, Gold data publication, and Power BI
  semantic model/report authoring.
- A production schema-migration procedure for protected append-only tables.
- A delivery completion manifest and expected-count/anomaly validation.
- Cross-table atomic publication or pinned source versions.
- An enforced snapshot batch-order/high-water mark.
- Interval tests for future dimensions (customer dimension and Bronze-backed
  staging interval tests are implemented).
- Recovery automation for replaying retained batches.
- CSV parser corruption checks and a comprehensive schema-collision policy.
- An explicit downstream policy for new extra columns.
- Scheduling, notifications, permissions, and retention automation.
- The Azure DevOps CI gate and UAT/Production CD rollout described in Part XII;
  the instructions and starter YAML are documented, not configured here.

These are real next decisions, not guarantees supplied by the existing tests.

## Tutorial completion check

Finish the implemented development path only when the raw and Landing
children pass independently, the selected Landing batch is consistent,
Bronze repeat/change checks have the intended effects, Silver and Gold gates
pass, independent reconciliation agrees, and the DW child and master record
the expected commit, target, identity, and results. Keep your own run evidence;
the historical results in this guide do not verify your environment.

The reporting and CI/CD sections define the remaining acceptance route:
create and query the semantic model before report visuals, then test review,
deployment bindings, and approvals before enabling production. Add semantic
refresh after successful DW completion only when the target model exists and
its refresh has been tested independently. Do not mark planned features,
security, scheduling, or production rollout complete merely because the
development data pipeline is green.

## Troubleshooting encountered during development

| Symptom | Interpretation/action |
|---|---|
| Wrong target principal | Re-copy and verify the SQL hostname |
| Named Pipes / host not found | Check spelling, including accidental double dots |
| Failed to invoke Azure CLI | Check CLI availability/login in that exact execution environment |
| Private-link/IP restriction | Use the approved network path; valid credentials alone are insufficient |
| Landing table not found | Check Lakehouse attachment, loader run, SQL endpoint visibility, database/schema/case |
| Files under a local driver path | Attach the Lakehouse; local `/lakehouse/default` assumptions are not proof of OneLake persistence |
| Unused `models.dbt_oyster_path.example` | Preserved starter configuration has no matching resource; unrelated to snapshot correctness |
| `dbt compile` needs a connection | Adapter introspection and `is_incremental()` can require live relation lookup; parse success is not a live SQL check |
| Transaction deadlocked, chosen as victim | Concurrent writes on Fabric Warehouse; the profile uses `threads: 1` (Iteration 59) |
| Invalid column on an append-only model | The protected table predates a source-contract change; migrate its schema (Iteration 57) |

## Final source index

- [Project defaults](../dbt_project.yml)
- [Development profile](../profiles.yml)
- [Landing source definitions](../models/000_source/src_landing_delta_core.yml)
- [Generator notebook](../../fabric-artifacts/040_Notebooks/030_Framework_notebooks/010_Landing_raw/nb_generate_deterministic_sample_data.Notebook/notebook-content.py)
- [CSV loader](../../fabric-artifacts/040_Notebooks/030_Framework_notebooks/020_Landing_delta/nb_csv_load_source_to_ld.Notebook/notebook-content.py)
- [JSON loader](../../fabric-artifacts/040_Notebooks/030_Framework_notebooks/020_Landing_delta/nb_json_load_source_to_ld.Notebook/notebook-content.py)
- [Landing pipeline](../../fabric-artifacts/030_Pipelines/040_Jobs/020_Landing_delta/pl_jb_landing_delta.DataPipeline/pipeline-content.json)
- [Master pipeline](../../fabric-artifacts/030_Pipelines/020_Flows/e316df99-b1e8-b45a-430b-9968433f6858.DataPipeline/pipeline-content.json)
- [Azure DevOps dbt runner](../../fabric-artifacts/040_Notebooks/030_Framework_notebooks/040_dbt/nb_run_dbt_devops.Notebook/notebook-content.py)
- [Bronze models](../models/010_bronze) and [snapshots](../snapshots)
- [Silver models](../models/020_silver) and [Gold models](../models/030_gold)
- [Schema tests](../models/core_schema.yml) and [singular reconciliation tests](../tests)
- [Gold spend snapshot](../models/030_gold/g_fct_periodic_spend_snapshot.sql)

**The development principle:** first name the data, then describe it, then test
the assumptions, then store history, then test that history. Add shared behaviour
once for every affected table; introduce a different mechanism only when the
data's meaning actually requires it.
