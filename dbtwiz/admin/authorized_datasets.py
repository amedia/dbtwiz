"""Reconcile authorized datasets on the datasets dbt models are built in.

An authorized dataset lets every view in another dataset read this dataset, without
the view's readers having access to it. It is set on a whole dataset, while dbt
configures models, so a dataset is managed when any of its models sets
`meta.authorized-datasets`, and all of its models must then set the same list.
"""

from collections import defaultdict
from typing import Any

from ..utils.logger import error, info

META_KEY = "authorized-datasets"
TARGET_TYPES = ["VIEWS"]


def _parse_targets(value: Any, node_name: str) -> frozenset[str]:
    """Normalize a meta value to a set of `project.dataset` strings."""
    from google.cloud.bigquery import DatasetReference

    if value is None:
        return frozenset()
    if isinstance(value, str):
        value = [value]
    targets = set()
    for target in value:
        try:
            ref = DatasetReference.from_string(target)
        except (TypeError, ValueError):
            raise ValueError(
                f"{node_name} - Invalid {META_KEY} entry {target!r}. "
                "Expected 'project.dataset'."
            ) from None
        targets.add(f"{ref.project}.{ref.dataset_id}")
    return frozenset(targets)


def _is_built_in_bigquery(node: dict) -> bool:
    config = node.get("config", {})
    return (
        node.get("resource_type") in ("model", "seed", "snapshot")
        and config.get("materialized") != "ephemeral"
        and not config.get("catalog_name")
    )


def resolve_authorized_datasets(
    manifest: dict,
) -> tuple[dict[tuple[str, str], frozenset[str]], list[str]]:
    """Resolve the authorized datasets of every managed dataset.

    Returns ({(project, dataset): targets}, errors). A dataset whose models disagree
    is left out and reported in errors.
    """
    declared: dict[tuple[str, str], dict[str, frozenset[str] | None]] = defaultdict(
        dict
    )
    invalid: set[tuple[str, str]] = set()
    errors: list[str] = []

    for node in manifest.get("nodes", {}).values():
        if not _is_built_in_bigquery(node):
            continue
        meta = node.get("config", {}).get("meta") or {}
        name = node.get("name", "")
        key = (node.get("database", ""), node.get("schema", ""))
        if META_KEY not in meta:
            declared[key][name] = None
            continue
        try:
            declared[key][name] = _parse_targets(meta[META_KEY], name)
        except ValueError as e:
            errors.append(f"{e} {key[0]}.{key[1]} is left unchanged.")
            invalid.add(key)

    desired: dict[tuple[str, str], frozenset[str]] = {}
    for key, by_model in declared.items():
        if key in invalid:
            continue
        values = set(by_model.values())
        if values == {None}:
            continue
        if len(values) > 1:
            listing = ", ".join(
                f"{name}: {sorted(v) if v is not None else 'not set'}"
                for name, v in sorted(by_model.items())
            )
            errors.append(
                f"{key[0]}.{key[1]} - Models in the dataset set different "
                f"{META_KEY}, so it is left unchanged ({listing})"
            )
            continue
        desired[key] = next(iter(values))

    return desired, errors


def _entry_target(entry: Any) -> str | None:
    if entry.entity_type != "dataset" or entry.dataset is None:
        return None
    return f"{entry.dataset.project}.{entry.dataset.dataset_id}"


def _current_targets(dataset: Any) -> frozenset[str]:
    return frozenset(
        t for t in (_entry_target(e) for e in dataset.access_entries) if t is not None
    )


def _dataset_entry(target: str) -> Any:
    from google.cloud.bigquery import AccessEntry

    entry = AccessEntry()
    entry.dataset = target
    entry.dataset_target_types = list(TARGET_TYPES)
    return entry


def _missing_targets(native_client: Any, targets: set[str]) -> set[str]:
    """Return the targets that don't exist, as BigQuery rejects the whole update.

    A target whose existence can't be read (no access to its project) is not
    reported, leaving the decision to BigQuery.
    """
    from google.api_core.exceptions import NotFound

    missing = set()
    for target in targets:
        try:
            native_client.get_dataset(target)
        except NotFound:
            missing.add(target)
        except Exception:
            pass
    return missing


def apply_authorized_datasets(
    native_client: Any,
    desired: dict[tuple[str, str], frozenset[str]],
    dry_run: bool,
) -> tuple[int, int]:
    """Add and revoke authorized datasets to reach the desired state.

    Returns (added, revoked) counts.
    """
    total_added = 0
    total_revoked = 0

    for (proj, dataset_id), targets in sorted(desired.items()):
        try:
            dataset = native_client.get_dataset(f"{proj}.{dataset_id}")
        except Exception as e:
            error(f"Could not fetch dataset {proj}.{dataset_id}", exception=e)
            continue

        current = _current_targets(dataset)
        adding = set(targets - current)
        revoking = set(current - targets)
        missing = _missing_targets(native_client, adding) if adding else set()
        adding -= missing
        if not adding and not revoking and not missing:
            continue

        parts = []
        if adding:
            parts.append(f"authorize {', '.join(sorted(adding))}")
        if revoking:
            parts.append(f"revoke {', '.join(sorted(revoking))}")
        info(
            f"- {dataset_id}" + (f" ({'; '.join(parts)})" if parts else ""),
            style="white",
        )
        for target in sorted(missing):
            info(
                f"  - {target} does not exist, so it is not authorized", style="yellow"
            )
        if not adding and not revoking:
            continue
        total_added += len(adding)
        total_revoked += len(revoking)

        if dry_run:
            continue

        kept = [e for e in dataset.access_entries if _entry_target(e) not in revoking]
        dataset.access_entries = kept + [_dataset_entry(t) for t in sorted(adding)]
        try:
            native_client.update_dataset(dataset, ["access_entries"])
        except Exception as e:
            error(
                f"Could not update authorized datasets of {proj}.{dataset_id}",
                exception=e,
            )

    return total_added, total_revoked
