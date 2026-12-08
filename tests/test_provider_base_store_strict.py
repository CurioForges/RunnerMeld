import unittest
from unittest.mock import AsyncMock

from runnermeld_provider_base.store import ProviderStore, StorageReadError


class StrictIdentity(unittest.IsolatedAsyncioTestCase):
    async def test_duplicate_mismatch_truncation_and_genuine_empty(self):
        sdk = AsyncMock()
        store = ProviderStore(sdk, "provider_fixture")
        row = {"record_id":"spec:a","data":{"spec_id":"a"}}
        for bad in ({"records":[row, row]}, {"records":[{**row,"record_id":"spec:b"}]},
                    {"records":[row],"has_more":True}, {"records":[row],"count":2},
                    {"records":[row],"total":"1"}, {"records":[row],"total":0}):
            sdk.storage_query.return_value = bad
            with self.assertRaises(StorageReadError):
                await store.load_specs(dict)
        sdk.storage_query.return_value = {"items":[], "count":0}
        self.assertEqual(await store.load_resources(), {})
        self.assertIsNone(await store.load_resource("a"))
        for bad in ({"records":[{"resource_id":"wrong"}]},
                    {"records":[{"resource_id":"a"}] * 2},
                    {"records":[{"resource_id":"a"}],"truncated":True}):
            sdk.storage_query.return_value = bad
            with self.assertRaises(StorageReadError):
                await store.load_resource("a")
