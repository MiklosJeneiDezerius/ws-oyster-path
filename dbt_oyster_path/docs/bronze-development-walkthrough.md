# Step-by-step tutorial: build the Oyster data platform iteratively

> **Current implementation:** use the implementation guide immediately below.
> This guide describes the checked-in project files. Source control does not
> prove deployment or successful execution in a target Fabric workspace; verify
> those separately before treating the platform as operational.

## Current implementation guide

### 1. Generate raw data

The checked-in generator
[nb_generate_deterministic_sample_data](../../fabric-artifacts/notebooks/nb_generate_deterministic_sample_data.Notebook/notebook-content.py)
creates Customer, Account, DebitCard and Transaction_Ledger CSV files in a
timestamped directory under `Files/oyster/landing_raw`. It also creates a nested
JSON version of Transaction_Ledger. It does not generate customer addresses.
The default is 83 customers; the master and raw child pipelines expose
`num_customers`.

### 2. Load Landing Delta

The [Landing pipeline](../../fabric-artifacts/030_Pipelines/040_Jobs/020_Landing_delta/pl_jb_landing_delta.DataPipeline/pipeline-content.json)
reads `Files/config/oyster_path_core/load_config.csv`, filters for active
Delta entries, and calls the CSV notebook for each selected entity, with a
parallelism of two. It sets `p_load_date` from the parameter or the current
Central European date. The CSV and JSON loaders treat it as an inclusive batch
date cutoff: they rebuild each selected table from all matching raw batches up
to and including that date. A historical date therefore recreates the source
state as of that day; future batches are ignored.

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
supports Transaction_Ledger. The checked-in Landing pipeline has CSV and JSON
branches selected by the configured file type. The current load configuration
marks all four active entities as CSV, so the current configured run uses the
CSV loader. Neither loader adds an address source to the core pipeline.

### 3. Configure and run dbt

The project is [dbt_oyster_demo_test_core](../dbt_project.yml), in the
`dbt_oyster_path` directory. [profiles.yml](../profiles.yml) defines a `dev`
Fabric target using CLI authentication, ODBC Driver 18, the `oystr` target
schema, and `DBT_SERVER` / `DBT_DATABASE` overrides. The default Warehouse is
`dw_oyster_path`; source definitions default to `lh_oyster_path.dbo` and use
`DBT_SOURCE_DATABASE` when overridden. Configure access and sign in using the
organization's approved process before executing commands. These local
commands assume the existing virtual environment is active:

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

```powershell
dbt build --profiles-dir . --select +path:models/020_silver --indirect-selection cautious
dbt build --profiles-dir . --select +path:models/030_gold --indirect-selection cautious
```

### 6. Pipeline and reporting artifacts

The checked-in [master pipeline](../../fabric-artifacts/030_Pipelines/020_Flows/e316df99-b1e8-b45a-430b-9968433f6858.DataPipeline/pipeline-content.json)
orders Generate Data, Load Delta, DW create and load, and semantic-model
refresh on success. The DW child references
[nb_run_dbt](../../fabric-artifacts/notebooks/nb_run_dbt.Notebook/notebook-content.py).
Despite its Git-related parameter names and notebook description, the current
notebook extracts `/lakehouse/default/Files/dbt/oyster-path-core-dbt.zip`; it
does not clone the `repo_url` or use `branch` / `dbt_subfolder` to select the
project. The ZIP must contain the intended project and profile. The notebook
uses a Fabric SQL token, runs `dbt debug` and the requested command, and retries
failed or skipped nodes once after a failed command.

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
bindings, refresh, or pipeline success. Run the build and data tests in an
authorized target environment and record fresh evidence before release.
