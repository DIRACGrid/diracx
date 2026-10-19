"""Unit tests for BaseOSDB and OpenSearch helper functions."""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from diracx.core.exceptions import InvalidQueryError
from diracx.db.os.utils import (
    OpenSearchDBUnavailableError,
    apply_search_filters,
    require_type,
)
from diracx.testing.osdb import DummyOSDB

DB_FIELDS = {
    "status": {"type": "keyword"},
    "job_id": {"type": "long"},
    "timestamp": {"type": "date"},
}


@pytest.fixture
def connection_kwargs() -> dict[str, Any]:
    return {"hosts": ["https://localhost:9200"], "verify_certs": False}


@pytest.fixture
def db(connection_kwargs):
    return DummyOSDB(connection_kwargs)


@pytest.fixture
async def live_db(db, mock_client):
    """DummyOSDB with client_context and __aenter__ already entered."""
    with patch("diracx.db.os.utils.AsyncOpenSearch", return_value=mock_client):
        async with db.client_context():
            async with db:
                yield db, mock_client


class TestRequireType:
    def test_passes_when_type_is_allowed(self):
        require_type("eq", "status", "keyword", {"keyword", "long"})  # must not raise

    def test_raises_for_disallowed_type(self):
        with pytest.raises(InvalidQueryError, match="Cannot apply"):
            require_type("eq", "status", "text", {"keyword", "long"})

    def test_raises_when_type_is_none(self):
        with pytest.raises(InvalidQueryError):
            require_type("sort", "missing_field", None, {"keyword"})

    @pytest.mark.parametrize(
        "op,ftype,allowed",
        [
            ("gt", "long", {"long", "date"}),
            ("lt", "date", {"long", "date"}),
            ("in", "keyword", {"keyword", "long", "date"}),
            ("neq", "long", {"keyword", "long", "date"}),
        ],
    )
    def test_valid_combinations(self, op, ftype, allowed):
        require_type(op, "field", ftype, allowed)  # must not raise


class TestApplySearchFilters:
    def test_empty_search_returns_empty_bool(self):
        result = apply_search_filters(DB_FIELDS, [])
        assert result == {"bool": {"must": [], "must_not": []}}

    def test_eq_operator(self):
        result = apply_search_filters(
            DB_FIELDS, [{"parameter": "status", "operator": "eq", "value": "Running"}]
        )
        assert {"term": {"status": {"value": "Running"}}} in result["bool"]["must"]

    def test_neq_operator(self):
        result = apply_search_filters(
            DB_FIELDS, [{"parameter": "status", "operator": "neq", "value": "Failed"}]
        )
        assert {"term": {"status": {"value": "Failed"}}} in result["bool"]["must_not"]

    def test_gt_operator(self):
        result = apply_search_filters(
            DB_FIELDS, [{"parameter": "job_id", "operator": "gt", "value": 100}]
        )
        assert {"range": {"job_id": {"gt": 100}}} in result["bool"]["must"]

    def test_lt_operator(self):
        result = apply_search_filters(
            DB_FIELDS, [{"parameter": "job_id", "operator": "lt", "value": 500}]
        )
        assert {"range": {"job_id": {"lt": 500}}} in result["bool"]["must"]

    def test_in_operator(self):
        values = ["Running", "Waiting"]
        result = apply_search_filters(
            DB_FIELDS,
            [{"parameter": "status", "operator": "in", "values": values}],
        )
        assert {"terms": {"status": values}} in result["bool"]["must"]

    def test_not_in_operator(self):
        values = ["Failed", "Killed"]
        result = apply_search_filters(
            DB_FIELDS,
            [{"parameter": "status", "operator": "not in", "values": values}],
        )
        assert {"terms": {"status": values}} in result["bool"]["must_not"]

    def test_multiple_filters_combined(self):
        search = [
            {"parameter": "status", "operator": "eq", "value": "Running"},
            {"parameter": "job_id", "operator": "gt", "value": 10},
            {"parameter": "status", "operator": "neq", "value": "Failed"},
        ]
        result = apply_search_filters(DB_FIELDS, search)
        assert len(result["bool"]["must"]) == 2
        assert len(result["bool"]["must_not"]) == 1

    def test_raises_for_unknown_field(self):
        with pytest.raises(InvalidQueryError, match="not included"):
            apply_search_filters(
                DB_FIELDS,
                [{"parameter": "nonexistent", "operator": "eq", "value": "x"}],
            )

    def test_raises_for_unknown_operator(self):
        with pytest.raises(InvalidQueryError, match="Unknown filter"):
            apply_search_filters(
                DB_FIELDS,
                [{"parameter": "status", "operator": "like", "value": "Run%"}],
            )

    def test_raises_for_wrong_type_on_gt(self):
        with pytest.raises(InvalidQueryError, match="Cannot apply"):
            apply_search_filters(
                DB_FIELDS,
                [{"parameter": "status", "operator": "gt", "value": "something"}],
            )

    def test_raises_for_wrong_type_on_range(self):
        with pytest.raises(InvalidQueryError):
            apply_search_filters(
                DB_FIELDS,
                [{"parameter": "status", "operator": "lt", "value": "x"}],
            )


class TestBaseOSDBInit:
    def test_client_raises_before_context(self, db):
        with pytest.raises(RuntimeError, match="used before entering"):
            _ = db.client

    def test_connection_kwargs_stored(self, db, connection_kwargs):
        assert db._connection_kwargs == connection_kwargs

    def test_index_name(self, db):
        assert db.index_name("lhcb", 42) == f"{db.index_prefix}-0m"
        assert db.index_name("lhcb", 2_500_000) == f"{db.index_prefix}-2m"

    def test_session_raises(self):
        with pytest.raises(NotImplementedError):
            DummyOSDB.session()


class TestAvailableUrls:
    def test_returns_parsed_env_var(self):
        kwargs = {"hosts": ["https://os:9200"]}
        ep = MagicMock()
        ep.name = "dummy"
        mock_settings = MagicMock()
        mock_settings.opensearch_dbs = {"dummy": json.dumps(kwargs)}

        with (
            patch("diracx.db.os.utils.select_from_extension", return_value=[ep]),
            patch("diracx.db.os.utils.FactorySettings", return_value=mock_settings),
        ):
            result = DummyOSDB.available_urls()
        assert result == {"dummy": kwargs}

    def test_skips_missing_env_var(self):
        ep = MagicMock()
        ep.name = "dummy"
        mock_settings = MagicMock()
        mock_settings.opensearch_dbs = {}
        with (
            patch("diracx.db.os.utils.select_from_extension", return_value=[ep]),
            patch("diracx.db.os.utils.FactorySettings", return_value=mock_settings),
        ):
            result = DummyOSDB.available_urls()
        assert result == {}

    def test_entry_point_name(self):
        """Extensions override a DB under the original entry point name."""

        class ExtensionOSDB(DummyOSDB):
            pass

        class UnregisteredOSDB(DummyOSDB):
            pass

        # The extension registers its override under the same name, first
        extension_ep, base_ep = MagicMock(), MagicMock()
        extension_ep.name = base_ep.name = "dummy"
        extension_ep.attr, extension_ep.load.return_value = (
            "ExtensionOSDB",
            ExtensionOSDB,
        )
        base_ep.attr, base_ep.load.return_value = "DummyOSDB", DummyOSDB
        with patch(
            "diracx.db.os.utils.select_from_extension",
            return_value=[extension_ep, base_ep],
        ):
            assert ExtensionOSDB.entry_point_name() == "dummy"
            assert DummyOSDB.entry_point_name() == "dummy"
            assert UnregisteredOSDB.entry_point_name() is None

    def test_raises_on_invalid_json(self):
        ep = MagicMock()
        ep.name = "dummy"
        mock_settings = MagicMock()
        mock_settings.opensearch_dbs = {"dummy": "not-json"}
        with (
            patch("diracx.db.os.utils.select_from_extension", return_value=[ep]),
            patch("diracx.db.os.utils.FactorySettings", return_value=mock_settings),
        ):
            with pytest.raises(json.JSONDecodeError):
                DummyOSDB.available_urls()


class TestAvailableImplementations:
    def test_returns_loaded_classes(self):
        ep = MagicMock()
        ep.load.return_value = DummyOSDB
        with patch("diracx.db.os.utils.select_from_extension", return_value=[ep]):
            result = DummyOSDB.available_implementations("dummy")
        assert result == [DummyOSDB]

    def test_raises_when_no_match(self):
        with patch("diracx.db.os.utils.select_from_extension", return_value=[]):
            with pytest.raises(NotImplementedError, match="db_name"):
                DummyOSDB.available_implementations("nonexistent")


class TestClientContext:
    async def test_client_available_inside_context(self, db, mock_client):
        with patch("diracx.db.os.utils.AsyncOpenSearch", return_value=mock_client):
            async with db.client_context():
                assert db.client is mock_client

    async def test_client_none_after_context_exits(self, db, mock_client):
        with patch("diracx.db.os.utils.AsyncOpenSearch", return_value=mock_client):
            async with db.client_context():
                pass
        assert db._client is None

    async def test_nesting_raises(self, db, mock_client):
        with patch("diracx.db.os.utils.AsyncOpenSearch", return_value=mock_client):
            async with db.client_context():
                with pytest.raises(AssertionError):
                    async with db.client_context():
                        pass


class TestAsyncContextManager:
    async def test_enters_successfully(self, db, mock_client):
        with patch("diracx.db.os.utils.AsyncOpenSearch", return_value=mock_client):
            async with db.client_context():
                async with db:
                    assert db._conn.get() is True
        assert db._conn.get() is False

    async def test_nesting_aenter_raises(self, db, mock_client):
        with patch("diracx.db.os.utils.AsyncOpenSearch", return_value=mock_client):
            async with db.client_context():
                async with db:
                    with pytest.raises(AssertionError):
                        async with db:
                            pass

    async def test_requires_client_context_first(self, db):
        with pytest.raises(AssertionError, match="client_context"):
            async with db:
                pass


class TestPing:
    async def test_ping_success(self, live_db):
        db, client = live_db
        client.ping.return_value = True
        await db.ping()  # must not raise

    async def test_ping_raises_when_unreachable(self, live_db):
        db, client = live_db
        client.ping.return_value = False
        with pytest.raises(OpenSearchDBUnavailableError):
            await db.ping()


class TestCreateIndexTemplate:
    async def test_calls_put_index_template(self, live_db):
        db, client = live_db
        await db.create_index_template()
        client.indices.put_index_template.assert_awaited_once()
        call_kwargs = client.indices.put_index_template.call_args
        assert call_kwargs.kwargs["name"] == db.index_prefix
        body = call_kwargs.kwargs["body"]
        assert body["index_patterns"] == [f"{db.index_prefix}*"]
        assert body["template"]["mappings"]["properties"] == db.fields

    async def test_raises_when_not_acknowledged(self, live_db):
        db, client = live_db
        client.indices.put_index_template.return_value = {"acknowledged": False}
        with pytest.raises(AssertionError):
            await db.create_index_template()


class TestUpsert:
    async def test_upsert_calls_client_update(self, live_db):
        db, client = live_db
        await db.upsert("lhcb", 42, {"status": "Running"})
        client.update.assert_awaited_once()
        kwargs = client.update.call_args.kwargs
        assert kwargs["id"] == 42
        assert kwargs["body"]["doc"] == {"status": "Running"}
        assert kwargs["body"]["doc_as_upsert"] is True

    async def test_upsert_uses_correct_index(self, live_db):
        db, client = live_db
        await db.upsert("lhcb", 42, {"status": "Running"})
        kwargs = client.update.call_args.kwargs
        assert kwargs["index"] == db.index_name("lhcb", 42)

    async def test_upsert_sets_retry_on_conflict(self, live_db):
        db, client = live_db
        await db.upsert("lhcb", 1, {})
        kwargs = client.update.call_args.kwargs
        assert kwargs["params"]["retry_on_conflict"] == 10


class TestBulkUpsert:
    async def test_bulk_upsert_success(self, live_db):
        db, _ = live_db
        documents = [
            ("lhcb", 1, {"status": "Running"}),
            ("lhcb", 2, {"status": "Done"}),
        ]

        with patch(
            "diracx.db.os.utils.async_bulk", new_callable=AsyncMock
        ) as mock_bulk:
            mock_bulk.return_value = (2, [])
            success, errors = await db.bulk_upsert(documents)

        assert success == 2
        assert errors == []

    async def test_bulk_upsert_returns_errors(self, live_db):
        db, _ = live_db
        error_entry = {
            "update": {"error": {"type": "some_error"}, "_id": 99, "_index": "idx"}
        }

        with patch(
            "diracx.db.os.utils.async_bulk", new_callable=AsyncMock
        ) as mock_bulk:
            mock_bulk.return_value = (0, [error_entry])
            success, errors = await db.bulk_upsert([("lhcb", 99, {})])

        assert success == 0
        assert errors == [error_entry]

    async def test_bulk_upsert_builds_correct_actions(self, live_db):
        db, _ = live_db
        documents = [("lhcb", 5, {"status": "Waiting"})]
        captured_actions = []

        async def fake_bulk(client, actions, **kwargs):
            captured_actions.extend(list(actions))
            return (1, [])

        with patch("diracx.db.os.utils.async_bulk", new=fake_bulk):
            await db.bulk_upsert(documents)

        assert len(captured_actions) == 1
        action = captured_actions[0]
        assert action["_op_type"] == "update"
        assert action["_id"] == 5
        assert action["doc"] == {"status": "Waiting"}
        assert action["doc_as_upsert"] is True
        assert action["retry_on_conflict"] == 10


class TestSearch:
    def _make_hit(self, source: dict) -> dict:
        return {"_source": source}

    async def test_returns_empty_list_when_no_hits(self, live_db):
        db, client = live_db
        client.search.return_value = {"hits": {"hits": []}}
        result = await db.search([], [], [])
        assert result == []

    async def test_returns_source_from_hits(self, live_db):
        db, client = live_db
        client.search.return_value = {
            "hits": {"hits": [self._make_hit({"status": "Running", "job_id": 1})]}
        }
        result = await db.search([], [], [])
        assert result == [{"status": "Running", "job_id": 1}]

    async def test_converts_date_strings_to_datetime(self, live_db):
        db, client = live_db
        client.search.return_value = {
            "hits": {
                "hits": [
                    self._make_hit({"DateField": "2024-01-15T10:30:00.000000+00:00"})
                ]
            }
        }
        result = await db.search([], [], [])
        assert result[0]["DateField"].tzinfo is not None
        assert result[0]["DateField"].year == 2024

    async def test_search_with_parameters_sets_source(self, live_db):
        db, client = live_db
        client.search.return_value = {"hits": {"hits": []}}
        await db.search(["status", "job_id"], [], [])
        body = client.search.call_args.kwargs["body"]
        assert body["_source"] == ["status", "job_id"]

    async def test_search_without_parameters_omits_source(self, live_db):
        db, client = live_db
        client.search.return_value = {"hits": {"hits": []}}
        await db.search([], [], [])
        body = client.search.call_args.kwargs["body"]
        assert "_source" not in body

    async def test_search_applies_sort(self, live_db):
        db, client = live_db
        client.search.return_value = {"hits": {"hits": []}}
        await db.search([], [], [{"parameter": "IntField", "direction": "asc"}])
        body = client.search.call_args.kwargs["body"]
        assert {"IntField": {"order": "asc"}} in body["sort"]

    async def test_search_raises_for_unsortable_field_type(self, live_db):
        db, _ = live_db
        with pytest.raises(InvalidQueryError, match="Cannot apply sort"):
            # "text" type is not in the allowed sort types
            original_fields = db.fields
            db.fields = {**original_fields, "text_field": {"type": "text"}}
            try:
                await db.search(
                    [], [], [{"parameter": "text_field", "direction": "asc"}]
                )
            finally:
                db.fields = original_fields

    async def test_search_with_pagination(self, live_db):
        db, client = live_db
        client.search.return_value = {"hits": {"hits": []}}
        await db.search([], [], [], per_page=25, page=3)
        params = client.search.call_args.kwargs["params"]
        assert params["from"] == 50  # (3-1) * 25
        assert params["size"] == 25

    async def test_search_without_page_omits_pagination_params(self, live_db):
        db, client = live_db
        client.search.return_value = {"hits": {"hits": []}}
        await db.search([], [], [], page=None)
        params = client.search.call_args.kwargs["params"]
        assert "from" not in params
        assert "size" not in params

    async def test_search_queries_correct_index_pattern(self, live_db):
        db, client = live_db
        client.search.return_value = {"hits": {"hits": []}}
        await db.search([], [], [])
        index_arg = client.search.call_args.kwargs["index"]
        assert index_arg == f"{db.index_prefix}*"
