# dbtwiz
Python package with CLI helper tool for dbt in GCP using BigQuery.
Although some functions are platform independent, the majority assume GCP and BigQuery is used.

## Installation

```
pip install git+https://github.com/amedia/dbtwiz
```

dbtwiz does not install dbt itself. It runs whichever `dbt` is first on PATH, either the dbt v2 binary or dbt-core, and `DBT_EXECUTABLE` picks a specific one when both are installed.

## Subcommands

These are the available subcommands for `dbtwiz`.
You can also run `dbtwiz --help`/`dbtwiz -h`, which will list the commands with more details.

[comment]: <> (START COMMAND DOCS)

- `model` - Create, validate, and manage dbt models
  - [`create`](docs/model_create.md) - Create new dbt model.
  - [`fix`](docs/model_fix.md) - Run sqlfmt and sqlfluff fix (dbt lint --fix on dbt v2) for staged and/or defined sql files.
  - [`inspect`](docs/model_inspect.md) - Output information about a given model.
  - [`lint`](docs/model_lint.md) - Run sqlfmt --diff and sqlfluff lint (dbt lint on dbt v2) for staged and/or defined sql files.
  - [`move`](docs/model_move.md) - Moves a model by copying to a new location with a new name, and/or by updating the references to the model by other dbt models.
  - [`validate`](docs/model_validate.md) - Validates the yml and sql files for a model.
- `source` - Create and manage dbt sources
  - [`create`](docs/source_create.md) - Create new dbt source
- [`build`](docs/build.md) - Build one or more dbt models with interactive selection or exact names.
- [`test`](docs/test.md) - Test dbt models with optional date specification.
- [`manifest`](docs/manifest.md) - Update dbt manifests for fast lookup and caching.
- `admin` - Production backfilling and administrative tasks
  - [`backfill`](docs/admin_backfill.md) - Backfill date-partitioned models in production for a specified date range. Spawns Cloud Run jobs to process multiple dates in parallel with configurable batch sizes. Use --retry to re-run only the failed tasks from the most recent execution. Without --batch-size, each batch is sized to finish within the prod job timeout: from the model's single-day run time in Elementary's run history (`incidents_elementary_dataset`), or, for models without history, from a dry run of a single day.
  - [`cleandev`](docs/admin_cleandev.md) - Delete all materializations in the dbt development dataset
  - [`orphaned`](docs/admin_orphaned.md) - List or delete orphaned materializations in the data warehouse
  - [`partition-expiry`](docs/admin_partition_expiry.md) - Checks for mismatched partition expiry and allows updating to correct.
  - [`restore`](docs/admin_restore.md) - Restore a deleted BigQuery table from a snapshot using time travel.
  - [`sync-descriptions`](docs/admin_sync_descriptions.md) - Sync dbt descriptions from a manifest to BigQuery tables and columns.
  - [`add-dataset-labels`](docs/admin_add_dataset_labels.md) - Add the configured dataset labels to the datasets of the models in a manifest.
  - [`detect-metadata-only-changes`](docs/admin_detect_metadata_only_changes.md) - Detect whether every change against a state manifest is metadata only.
  - [`update-clustering`](docs/admin_update_clustering.md) - Update clustering configuration for a BigQuery table and re-cluster existing rows.
  - [`update-grants`](docs/admin_update_grants.md) - Update BigQuery table IAM grants and authorized datasets for all dbt models based on manifest configuration.
  - [`incident-alert`](docs/admin_incident_alert.md) - Post to Slack when a job's latest run escalated or cleared an incident.
  - [`incident-report`](docs/admin_incident_report.md) - Render a page of open and recently cleared incidents.

[comment]: <> (END COMMAND DOCS)

## Configuration

### Project config
Depending on the specific subcommand, there are some configuration settings defined in a `pyproject.toml` file that the tool will look for.

The tool will give you a warning when you run a commmand that needs one of the config elements should it be missing, so you don't need to add them all before they become relevant.

```toml
[tool.dbtwiz.project]
# Config for default number of days per batch when running backfill.
# Used as fallback when auto batch size calculation fails, and as the cap on
# estimated batch sizes. A model's own `meta.backfill_batch_size` is not capped.
backfill_default_batch_size = 30
# Config for bucket containing dbt manifest.json at the top level
bucket_state_project = ""           # Project name for bucket
bucket_state_identifier = ""        # Bucket name

# Config for service account used for backfill and cleanup of orphaned models in prod
service_account_project = ""        # Project name for where service account actions are run
service_account_identifier = ""     # Name of service account
service_account_region = ""         # Region for where service account actions are run

# Config for user actions
user_project = ""                   # Project name for where user queries are run

# Config for docker image used for backfill
docker_image_url_dbt = ""           # Url for docker image
docker_image_profiles_path = ""     # Path to profiles dir in docker image
docker_image_manifest_path = ""     # Path to manifest in docker image

# Config for orphaned dbt models cleanup
orphan_cleanup_bq_region = ""       # The region where data is materialized (e.g. region-eu)
orphan_cleanup_projects = [""]      # Which projects to look for orphaned models in (e.g. prod)
orphan_cleanup_skip_projects = [""] # Which projects not to look for orphaned moels in (e.g. dev)

# Labels `dbtwiz admin add-dataset-labels` adds to the datasets of the models in a
# manifest, so their storage cost can be attributed. Labels a dataset already has are
# left alone. Only datasets in dataset_labels_projects are labelled, since a model can
# write to a dataset in another team's project. Either one unset makes the command a no-op.
dataset_labels = { app = "dbt" }
dataset_labels_projects = [""]      # Projects whose datasets dbt creates

# On dbt v2, let `dbtwiz model validate` check models with the project's own
# `dbt check` checks instead of dbtwiz's name-against-folder, primary key and
# model config rules.
# Ignored on dbt-core, where `dbt check` does not exist.
validate_with_dbt_check = false

# Metadata categories `dbtwiz admin detect-metadata-only-changes` treats as
# metadata when no --ignore is given: description, tags, meta and freshness.
# Unset means all.
state_ignore = ["description", "tags", "meta", "freshness"]

# Project variables offered as data expiration policies when creating an
# incremental model, in the order they should be listed. The selected variable
# is written to the model as partition_expiration_days = "{{ var('<name>') }}",
# and the number of days shown in the prompt is read from the variable itself
# in dbt_project.yml or vars.yml — declare each variable only once, there.
expiration_vars = [
  { var = "temporary-data-expiration",   description = "Short-lived working data" },
  { var = "behavioural-data-expiration", description = "Behavioural and event data" },
  { var = "customer-data-expiration",    description = "Customer master data" },
]

# Layer layout — required. Map each logical layer name to its folder under
# models/, the abbreviation used as the model name prefix
# (<abbr>_<domain>__<name>), and an optional description shown in the
# interactive `dbtwiz model create` prompt.
[tool.dbtwiz.project.layers]
staging      = { folder = "1_staging",      abbreviation = "stg", description = "Initial building blocks mapping the source data" }
intermediate = { folder = "2_intermediate", abbreviation = "int", description = "Logic to prepare data to be joined into products at later stages" }
marts        = { folder = "3_marts",        abbreviation = "mrt", description = "Data products made available to several consumers" }
bespoke      = { folder = "4_bespoke",      abbreviation = "bsp", description = "Data products tailored to one specific consumer" }

# Model config rules — optional. Assertions on a model's own config block, checked
# by `dbtwiz model validate`. Declare one table per rule; a project that declares
# none gets no extra checks. See "Model config rules" below.
[[tool.dbtwiz.project.model_config_rules]]
require = ["meta.owner"]
message = "Every model must name an owner"

[[tool.dbtwiz.project.model_config_rules]]
when    = { "meta.classification" = "sensitive", "materialized" = "incremental" }
require = ["partition_expiration_days"]
max     = { "partition_expiration_days" = "{{ var('sensitive-data-retention') }}" }
message = "Sensitive data must expire, and no later than the retention cap"
```

#### Model config rules
Each rule in `[[tool.dbtwiz.project.model_config_rules]]` applies to a model when all its
conditions match, and then asserts something about that model's own `config` block. Paths
are dotted, so `meta.owner` addresses `config.meta.owner`. dbtwiz has no notion of what a
rule means: the keys, values and wording are all the project's own.

| Key | Meaning |
|---|---|
| `when` | Config path → the value it must equal for the rule to apply. Omit to always apply. |
| `require` | Config paths that must be set. |
| `forbid` | Config path → values it must not have. |
| `max` / `min` | Config path → a numeric bound, checked when the path is set. |
| `message` | Why the rule exists. Shown with each violation, so write it for whoever hits it. |

Numbers may be written as literals (`1096`) or as variable references
(`"{{ var('sensitive-data-retention') }}"`), on either side of a comparison. References are
resolved from the project's variables in `dbt_project.yml` and `vars.yml`, so rules compare
the number a model actually gets rather than how a model happens to spell it, and the bound
stays in one place. A value that cannot be resolved is reported rather than passed over.

Rules see only what the model's own yml declares - config inherited from `dbt_project.yml`
is not visible to them. Anything needing more than these keys belongs in a dbt test.

### User config
The default configuration of _dbtwiz_ will be installed the first time you run it, but you
may want to adjust some settings from the get-go to fit your environment.

The config settings are stored in a file `config.toml` in the `dbtwiz` folder within
your user's app settings directory:
- `~/.config/dbtwiz/config.toml` for GitHub Codespaces or local Linux environments
- `%appdata%/dbtwiz/config.toml` for Windows

If dbtwiz looks up a user config file and it doesn't exist, it will be created with
default settings according to your platform. It might look like this:

```toml
# When true, check for existing GCP auth token, and ask for
# automatic reauthentication if needed.
auth_check = true

# Command for opening model source files in editor, with empty
# curly braces where the file path should be inserted. If curly
# braces are left out, the file name will be appended at the end.
# Some examples:
# - Visual Studio Code: "code {}"
# - Emacs (with running server): "emacsclient -n {}"
editor_command = "code {}"

# Enable debug logging of some internal dbtwiz operations. You won't
# need this unless you're working on or helping troubleshoot dbtwiz.
log_debug = false

# Command for showing prerendered model info files in the interactive
# fzf-based selector. A sensible default is chosen based on the
# current platform.
sql_formatter = "fmt -s"

# Set to "light" to use a color scheme suitable for a light background,
# or to "dark" for better contrasts against a dark background.
theme = "light"
```

## Development

```
# where you keep locally checked out repos:
git clone git@github.com:amedia/dbtwiz

# inside the virtual environment of your dbt project:
pip install -e <local-path-to-dbtwiz-repository>
```

## Releasing

Releases are driven by [`mise`](https://mise.jdx.dev/). Instead of hand-editing the
version and clicking "Draft a new release" on GitHub, two commands take care of the
version bump and the tag; a GitHub Action then creates the Release with notes
generated automatically from the merged PRs.

```
# 1. Open the release PR: bumps the version in pyproject.toml, updates the
#    lockfile, and opens a PR.
mise run release X.Y.Z

# 2. Get the PR reviewed and merged as usual.

# 3. Tag the merged commit — this triggers the Release workflow
#    (.github/workflows/release.yml), which creates the GitHub Release.
mise run tag X.Y.Z
```

Release notes come from GitHub's own PR-based generator, so each merged PR shows up
as one line using its title. Squash-merging keeps that mapping clean (one PR → one
commit); merge/rebase merges still work, they just expose the individual commits
rather than a single PR entry.
