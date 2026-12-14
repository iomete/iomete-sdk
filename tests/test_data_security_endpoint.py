import unittest
import warnings
from unittest.mock import patch

from iomete_sdk.api_utils import APIUtils
from iomete_sdk.security import DataSecurityApiClient


class TestDataSecurityEndpoint(unittest.TestCase):
    def test_uses_admin_endpoint_with_or_without_domain(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", FutureWarning)
            clients = [
                DataSecurityApiClient(host="https://h", api_key="k"),
                DataSecurityApiClient(host="https://h", api_key="k", domain="d"),
                DataSecurityApiClient("https://h", "k", "d"),
            ]

        for client in clients:
            with patch.object(APIUtils, "call", return_value=[]) as call:
                client.get_masking_policies()
                client.delete_access_policy_by_id(5)

            self.assertEqual(call.call_args_list[0].kwargs,
                             {"method": "GET", "url": "https://h/api/v1/admin/data-security/mask/policy"})
            self.assertEqual(call.call_args_list[1].kwargs,
                             {"method": "DELETE", "url": "https://h/api/v1/admin/data-security/access/policy/5"})

    def test_warns_when_domain_is_passed(self):
        with self.assertWarns(FutureWarning) as caught:
            DataSecurityApiClient("https://h", "k", "d")

        self.assertEqual(caught.filename, __file__)

        with warnings.catch_warnings():
            warnings.simplefilter("error")
            DataSecurityApiClient(host="https://h", api_key="k")

    def test_repr_hides_api_key(self):
        client = DataSecurityApiClient(host="https://h", api_key="secret-key")

        self.assertNotIn("secret-key", repr(client))
        self.assertEqual(client.api_key, "secret-key")
