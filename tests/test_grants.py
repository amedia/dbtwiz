"""Tests for resolving and diffing grants in update-grants."""

from unittest.mock import patch

from dbtwiz.admin.grants import (
    _apply_grants_changes,
    _collect_pending_changes,
    _resolve_all_grants,
)

ROLE = "roles/bigquery.dataViewer"
TEAMS = {"team-a": {"principal": "group:team-a@example.com"}}


def _node(name, schema="ds", teams=None):
    meta = {"teams": teams} if teams else {}
    return {
        "resource_type": "model",
        "package_name": "proj",
        "name": name,
        "database": "proj",
        "schema": schema,
        "config": {"materialized": "table", "meta": meta},
    }


def _resolve(*nodes, skip_schemas=()):
    manifest = {"nodes": {f"model.proj.{n['name']}": n for n in nodes}}
    return _resolve_all_grants(manifest, TEAMS, {}, {}, ROLE, "", set(skip_schemas))


def test_model_with_grants_resolves_its_readers():
    desired = _resolve(_node("owned", teams="team-a"))
    assert desired[("proj", "ds")]["owned"] == {ROLE: ["group:team-a@example.com"]}


def test_model_without_grants_resolves_to_no_readers():
    desired = _resolve(_node("unowned"))
    assert desired[("proj", "ds")]["unowned"] == {ROLE: []}


def test_model_without_grants_in_a_skipped_schema_is_left_alone():
    desired = _resolve(_node("alert", schema="alerts"), skip_schemas=["alerts"])
    assert ("proj", "alerts") not in desired


def test_model_without_grants_in_an_elementary_schema_is_left_alone():
    desired = _resolve(_node("run", schema="dbt_elementary"))
    assert ("proj", "dbt_elementary") not in desired


def test_readers_of_a_model_without_grants_are_revoked():
    desired = _resolve(_node("unowned"))
    current = {("proj", "ds"): {"unowned": {ROLE: ["group:old@example.com"]}}}
    [(_, _, table, _, members, granting, revoking)] = _collect_pending_changes(
        desired, current, ROLE
    )
    assert (table, members, granting, revoking) == (
        "unowned",
        set(),
        set(),
        {"group:old@example.com"},
    )


def test_dry_run_lists_the_principals_it_revokes():
    desired = _resolve(_node("owned", teams="team-a"))
    current = {
        ("proj", "ds"): {
            "owned": {ROLE: ["group:old-b@example.com", "group:old-a@example.com"]}
        }
    }
    with patch("dbtwiz.admin.grants.info") as info:
        _apply_grants_changes(None, desired, current, ROLE, dry_run=True)
    info.assert_any_call(
        "- ds.owned (1 grant, 2 revokes: group:old-a@example.com, group:old-b@example.com)",
        style="white",
    )
