"""Tests for resolving and reconciling authorized datasets in update-grants."""

from unittest.mock import patch

from google.api_core.exceptions import Forbidden, NotFound
from google.cloud.bigquery import AccessEntry

from dbtwiz.admin.authorized_datasets import (
    apply_authorized_datasets,
    resolve_authorized_datasets,
)


def _node(name, schema="shared", authorized=None, materialized="view"):
    meta = {} if authorized is None else {"authorized-datasets": authorized}
    return {
        "resource_type": "model",
        "name": name,
        "database": "proj",
        "schema": schema,
        "config": {"materialized": materialized, "meta": meta},
    }


def _resolve(*nodes):
    return resolve_authorized_datasets(
        {"nodes": {f"model.proj.{n['name']}": n for n in nodes}}
    )


def _authorized(target):
    entry = AccessEntry()
    entry.dataset = target
    entry.dataset_target_types = ["VIEWS"]
    return entry


class FakeDataset:
    def __init__(self, entries):
        self.access_entries = entries


class FakeClient:
    def __init__(self, datasets, forbidden=()):
        self.datasets = datasets
        self.forbidden = set(forbidden)
        self.updated = []

    def get_dataset(self, ref):
        if ref in self.forbidden:
            raise Forbidden(ref)
        if ref not in self.datasets:
            raise NotFound(ref)
        return self.datasets[ref]

    def update_dataset(self, dataset, fields):
        self.updated.append((dataset, fields))


def _targets(dataset):
    return sorted(
        f"{e.dataset.project}.{e.dataset.dataset_id}"
        for e in dataset.access_entries
        if e.entity_type == "dataset"
    )


def test_dataset_without_the_meta_key_is_not_managed():
    desired, errors = _resolve(_node("a", authorized=None))
    assert desired == {} and errors == []


def test_models_that_agree_set_the_dataset():
    desired, errors = _resolve(
        _node("a", authorized=["other.views"]), _node("b", authorized="other.views")
    )
    assert desired == {("proj", "shared"): frozenset({"other.views"})}
    assert errors == []


def test_an_empty_list_manages_the_dataset_with_no_authorized_datasets():
    desired, _ = _resolve(_node("a", authorized=[]))
    assert desired == {("proj", "shared"): frozenset()}


def test_models_that_disagree_leave_the_dataset_unchanged():
    desired, errors = _resolve(
        _node("a", authorized=["other.views"]), _node("b", authorized=None)
    )
    assert desired == {}
    assert len(errors) == 1 and "proj.shared" in errors[0]


def test_ephemeral_models_are_ignored():
    desired, errors = _resolve(
        _node("a", authorized=["other.views"]), _node("b", materialized="ephemeral")
    )
    assert desired == {("proj", "shared"): frozenset({"other.views"})}
    assert errors == []


def test_invalid_target_leaves_the_dataset_unchanged_with_one_error():
    desired, errors = _resolve(
        _node("a", authorized=["not-a-dataset"]),
        _node("b", authorized=["not-a-dataset"]),
    )
    assert desired == {}
    assert len(errors) == 2 and all("not-a-dataset" in e for e in errors)


def test_domain_scoped_project_is_accepted():
    desired, errors = _resolve(_node("a", authorized=["example.com:proj.views"]))
    assert desired == {("proj", "shared"): frozenset({"example.com:proj.views"})}
    assert errors == []


def test_adds_missing_and_revokes_unlisted_entries_keeping_principals():
    reader = AccessEntry("READER", "groupByEmail", "readers@example.com")
    dataset = FakeDataset([reader, _authorized("old.views")])
    client = FakeClient(
        {"proj.shared": dataset, "new.views": object(), "old.views": object()}
    )
    added, revoked = apply_authorized_datasets(
        client, {("proj", "shared"): frozenset({"new.views"})}, dry_run=False
    )
    assert (added, revoked) == (1, 1)
    assert reader in dataset.access_entries
    assert _targets(dataset) == ["new.views"]
    assert client.updated == [(dataset, ["access_entries"])]


def test_missing_target_is_left_out():
    dataset = FakeDataset([])
    client = FakeClient({"proj.shared": dataset, "new.views": object()})
    added, _ = apply_authorized_datasets(
        client,
        {("proj", "shared"): frozenset({"new.views", "missing.views"})},
        dry_run=False,
    )
    assert added == 1
    assert _targets(dataset) == ["new.views"]


def test_missing_target_is_reported_under_its_own_dataset():
    client = FakeClient(
        {"proj.a": FakeDataset([]), "proj.b": FakeDataset([]), "a.views": object()}
    )
    with patch("dbtwiz.admin.authorized_datasets.info") as info:
        apply_authorized_datasets(
            client,
            {
                ("proj", "a"): frozenset({"a.views"}),
                ("proj", "b"): frozenset({"missing.views"}),
            },
            dry_run=True,
        )
    assert [c.args[0] for c in info.call_args_list] == [
        "- a (authorize a.views)",
        "- b",
        "  - missing.views does not exist, so it is not authorized",
    ]


def test_target_that_cannot_be_read_is_kept():
    dataset = FakeDataset([])
    client = FakeClient({"proj.shared": dataset}, forbidden={"other.views"})
    added, _ = apply_authorized_datasets(
        client, {("proj", "shared"): frozenset({"other.views"})}, dry_run=False
    )
    assert added == 1
    assert _targets(dataset) == ["other.views"]


def test_dry_run_changes_nothing():
    dataset = FakeDataset([_authorized("old.views")])
    client = FakeClient({"proj.shared": dataset})
    assert apply_authorized_datasets(
        client, {("proj", "shared"): frozenset()}, dry_run=True
    ) == (0, 1)
    assert _targets(dataset) == ["old.views"]
    assert client.updated == []


def test_dataset_already_in_sync_is_not_updated():
    dataset = FakeDataset([_authorized("other.views")])
    client = FakeClient({"proj.shared": dataset, "other.views": object()})
    assert apply_authorized_datasets(
        client, {("proj", "shared"): frozenset({"other.views"})}, dry_run=False
    ) == (0, 0)
    assert client.updated == []
