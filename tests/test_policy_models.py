import json
import unittest
from dataclasses import dataclass, field
from typing import List, Union

from iomete_sdk.security.policy_models import _CamelCaseJson, AccessPolicyView, DataMaskPolicyView, RowFilterPolicyView, \
    DataMaskPolicyItem, RowFilterPolicyItem, AccessPolicyResource, AccessType, AccessPolicyItem, DataMaskPolicyResource, \
    RowFilterPolicyResource, ValidityPeriod, ResourceInclusionType, PolicyPriority, DataMaskType


class TestPolicyModels(unittest.TestCase):
    def setUp(self):
        self.access_policy = AccessPolicyView(
            id=7,
            is_enabled=False,
            name="n",
            description="d",
            validity_period=ValidityPeriod(start_time="2024/01/01 00:00:00", end_time="2025/01/01 00:00:00",
                                           time_zone="Europe/Berlin"),
            priority=PolicyPriority.OVERRIDE,
            resources=[AccessPolicyResource(databases=["db"], tables=["t"], columns=["c"],
                                            columns_inclusion_type=ResourceInclusionType.EXCLUDE)],
            allow_policy_items=[AccessPolicyItem(accesses=[AccessType.SELECT, AccessType.UPDATE], users=["{USER}"])],
            deny_policy_items=[AccessPolicyItem(groups=["g"], accesses=[AccessType.DROP])]
        )

    def test_access_policy_to_dict(self):
        policy_dict = self.access_policy.to_dict()

        self.assertEqual(policy_dict, {
            "id": 7, "isEnabled": False, "name": "n", "description": "d",
            "validityPeriod": {"startTime": "2024/01/01 00:00:00", "endTime": "2025/01/01 00:00:00",
                               "timeZone": "Europe/Berlin"},
            "priority": "OVERRIDE",
            "resources": [{"databases": ["db"], "databasesInclusionType": "INCLUDE", "tables": ["t"],
                           "tablesInclusionType": "INCLUDE", "columns": ["c"], "columnsInclusionType": "EXCLUDE"}],
            "allowPolicyItems": [{"users": ["{USER}"], "groups": None, "roles": None, "accesses": ["SELECT", "UPDATE"]}],
            "allowExceptions": None,
            "denyPolicyItems": [{"users": None, "groups": ["g"], "roles": None, "accesses": ["DROP"]}],
            "denyExceptions": None
        })
        self.assertIsInstance(policy_dict["priority"], PolicyPriority)
        self.assertIsInstance(policy_dict["allowPolicyItems"][0]["accesses"][0], AccessType)
        self.assertEqual(json.loads(json.dumps(policy_dict))["priority"], "OVERRIDE")

    def test_masking_policy_to_dict(self):
        policy = DataMaskPolicyView(
            id=3,
            name="m",
            resources=[DataMaskPolicyResource("db", "t", "c")],
            data_mask_policy_items=[DataMaskPolicyItem(data_mask_type=DataMaskType.CUSTOM,
                                                       data_mask_custom_expr="upper({col})", roles=["r"])]
        )

        self.assertEqual(policy.to_dict(), {
            "id": 3, "isEnabled": True, "name": "m", "description": None, "validityPeriod": None,
            "priority": "NORMAL",
            "resources": [{"database": "db", "table": "t", "column": "c"}],
            "dataMaskPolicyItems": [{"dataMaskType": "CUSTOM", "dataMaskCustomExpr": "upper({col})",
                                     "users": None, "groups": None, "roles": ["r"], "dataMaskConditionExpr": None}]
        })

    def test_masking_policy_item_defaults_to_mask_type(self):
        self.assertEqual(DataMaskPolicyItem().to_dict(), {
            "dataMaskType": "MASK", "dataMaskCustomExpr": None, "users": None, "groups": None, "roles": None,
            "dataMaskConditionExpr": None
        })

    def test_filter_policy_to_dict(self):
        policy = RowFilterPolicyView(
            name="f",
            resources=[RowFilterPolicyResource("db", "t")],
            row_filter_policy_items=[RowFilterPolicyItem(filter_expr="x = 1", groups=["g"])]
        )

        self.assertEqual(policy.to_dict(), {
            "id": None, "isEnabled": True, "name": "f", "description": None, "validityPeriod": None,
            "priority": "NORMAL",
            "resources": [{"database": "db", "table": "t"}],
            "rowFilterPolicyItems": [{"filterExpr": "x = 1", "users": None, "groups": ["g"], "roles": None}]
        })

    def test_access_policy_from_dict_ignores_unknown_keys_and_fills_defaults(self):
        policy = AccessPolicyView.from_dict({
            "id": 42, "isEnabled": True, "name": "p", "description": None,
            "validityPeriod": {"startTime": "2024/01/01 00:00:00", "endTime": None, "timeZone": "Asia/Tokyo",
                               "extra": 1},
            "priority": "OVERRIDE",
            "resources": [{"databases": ["db"], "databasesInclusionType": "EXCLUDE", "tables": ["t"],
                           "columns": ["*"], "unknown": "x"}],
            "allowPolicyItems": [{"users": ["u"], "accesses": ["SELECT", "READ"], "delegateAdmin": False}],
            "createdAt": "2024-01-01T00:00:00Z"
        })

        self.assertEqual(policy, AccessPolicyView(
            id=42,
            is_enabled=True,
            name="p",
            validity_period=ValidityPeriod(start_time="2024/01/01 00:00:00", time_zone="Asia/Tokyo"),
            priority=PolicyPriority.OVERRIDE,
            resources=[AccessPolicyResource(databases=["db"], databases_inclusion_type=ResourceInclusionType.EXCLUDE,
                                            tables=["t"], columns=["*"])],
            allow_policy_items=[AccessPolicyItem(users=["u"], accesses=[AccessType.SELECT, AccessType.READ])]
        ))
        self.assertIsInstance(policy.priority, PolicyPriority)
        self.assertIsInstance(policy.allow_policy_items[0].accesses[1], AccessType)

    def test_masking_policy_from_dict(self):
        policy = DataMaskPolicyView.from_dict({
            "id": 1, "name": "m",
            "resources": [{"database": "db", "table": "t", "column": "c"}],
            "dataMaskPolicyItems": [{"dataMaskType": "MASK_HASH", "users": ["u"]}]
        })

        self.assertEqual(policy, DataMaskPolicyView(
            id=1,
            name="m",
            resources=[DataMaskPolicyResource(database="db", table="t", column="c")],
            data_mask_policy_items=[DataMaskPolicyItem(data_mask_type="MASK_HASH", users=["u"])]
        ))

    def test_masking_policy_condition_expr_round_trip(self):
        payload = {"dataMaskPolicyItems": [{"dataMaskType": "MASK", "dataMaskConditionExpr": "{col} > 0"}]}

        policy = DataMaskPolicyView.from_dict(payload)

        self.assertEqual(policy.data_mask_policy_items[0].data_mask_condition_expr, "{col} > 0")
        self.assertEqual(policy.to_dict()["dataMaskPolicyItems"][0]["dataMaskConditionExpr"], "{col} > 0")

    def test_access_policy_from_dict_decodes_all_server_access_types(self):
        values = ["ALL", "CREATE_DATABASE", "DROP_DATABASE", "ALTER_DATABASE", "CREATE", "DROP", "ALTER", "SELECT",
                  "INSERT", "UPDATE", "DELETE", "READ", "WRITE", "REFRESH"]

        item = AccessPolicyItem.from_dict({"accesses": values})

        self.assertEqual(item.accesses, [AccessType(value) for value in values])
        for access in item.accesses:
            self.assertIsInstance(access, AccessType)

    def test_from_dict_keeps_unknown_enum_values(self):
        payload = {"priority": "URGENT", "allowPolicyItems": [{"accesses": ["SELECT", "FUTURE_ACCESS"]}]}

        policy = AccessPolicyView.from_dict(payload)

        self.assertEqual(policy.priority, "URGENT")
        self.assertNotIsInstance(policy.priority, PolicyPriority)
        self.assertEqual(policy.allow_policy_items[0].accesses, [AccessType.SELECT, "FUTURE_ACCESS"])
        self.assertIsInstance(policy.allow_policy_items[0].accesses[0], AccessType)
        self.assertNotIsInstance(policy.allow_policy_items[0].accesses[1], AccessType)
        self.assertEqual(policy.to_dict()["priority"], "URGENT")
        self.assertEqual(policy.to_dict()["allowPolicyItems"][0]["accesses"], ["SELECT", "FUTURE_ACCESS"])

    def test_filter_policy_from_dict(self):
        policy = RowFilterPolicyView.from_dict({
            "name": "f",
            "resources": [{"database": "db", "table": "t"}],
            "rowFilterPolicyItems": [{"filterExpr": "a=1", "roles": ["r"]}]
        })

        self.assertEqual(policy, RowFilterPolicyView(
            name="f",
            resources=[RowFilterPolicyResource(database="db", table="t")],
            row_filter_policy_items=[RowFilterPolicyItem(filter_expr="a=1", roles=["r"])]
        ))

    def test_from_dict_accepts_snake_case_keys(self):
        policy = AccessPolicyView.from_dict({"is_enabled": False, "validity_period": {"time_zone": "X"}, "name": "s"})

        self.assertEqual(policy, AccessPolicyView(is_enabled=False, validity_period=ValidityPeriod(time_zone="X"),
                                                  name="s"))

    def test_from_dict_empty_uses_defaults(self):
        self.assertEqual(AccessPolicyView.from_dict({}), AccessPolicyView())
        self.assertEqual(DataMaskPolicyItem.from_dict({}), DataMaskPolicyItem())

    def test_json_round_trip(self):
        self.assertEqual(AccessPolicyView.from_json(self.access_policy.to_json()), self.access_policy)
        self.assertEqual(json.loads(self.access_policy.to_json()), json.loads(json.dumps(self.access_policy.to_dict())))

    def test_legacy_keyword_arguments_are_accepted(self):
        policy_dict = self.access_policy.to_dict(encode_json=True)

        self.assertEqual(policy_dict, self.access_policy.to_dict())
        self.assertIsInstance(policy_dict["priority"], PolicyPriority)
        self.assertEqual(AccessPolicyView.from_dict(policy_dict, infer_missing=True), self.access_policy)
        self.assertEqual(AccessPolicyView.from_dict(kvs=policy_dict), self.access_policy)
        self.assertEqual(AccessPolicyView.from_json(self.access_policy.to_json(), infer_missing=True),
                         self.access_policy)

    def test_from_dict_keeps_nested_model_instances(self):
        validity_period = ValidityPeriod(time_zone="X")
        item = AccessPolicyItem(users=["u"])

        policy = AccessPolicyView.from_dict({"validityPeriod": validity_period, "allowPolicyItems": [item]})

        self.assertIs(policy.validity_period, validity_period)
        self.assertIs(policy.allow_policy_items[0], item)

    def test_from_dict_supports_pipe_optional_annotations(self):
        @dataclass
        class Model(_CamelCaseJson):
            validity_period: ValidityPeriod | None = None
            items: list[AccessPolicyItem] | None = None

        model = Model.from_dict({"validityPeriod": {"timeZone": "X"}, "items": [{"accesses": ["READ"]}]})

        self.assertEqual(model, Model(validity_period=ValidityPeriod(time_zone="X"),
                                      items=[AccessPolicyItem(accesses=[AccessType.READ])]))
        self.assertEqual(Model.from_dict({"validityPeriod": None}), Model())

    def test_from_dict_rejects_non_mapping_payloads(self):
        for payload in ["x", ["x"], None, 5]:
            with self.assertRaises(TypeError):
                AccessPolicyView.from_dict(payload)
        for payload in [{"validityPeriod": "x"}, {"validityPeriod": [1]}, {"allowPolicyItems": ["x"]},
                        {"allowPolicyItems": "ab"}]:
            with self.assertRaises(TypeError):
                AccessPolicyView.from_dict(payload)

    def test_from_dict_returns_model_instance_unchanged(self):
        self.assertIs(AccessPolicyView.from_dict(self.access_policy), self.access_policy)

    def test_from_dict_passes_through_multi_member_unions(self):
        @dataclass
        class Model(_CamelCaseJson):
            value: Union[int, str, None] = None
            pipe_value: int | str = 0

        self.assertEqual(Model.from_dict({"value": "a", "pipeValue": 5}), Model(value="a", pipe_value=5))

    def test_from_dict_passes_through_bare_list(self):
        @dataclass
        class Model(_CamelCaseJson):
            values: List = None

        self.assertEqual(Model.from_dict({"values": [1, "a"]}), Model(values=[1, "a"]))

    def test_from_dict_passes_through_plain_dataclass_fields(self):
        @dataclass
        class Plain:
            name: str = None

        @dataclass
        class Model(_CamelCaseJson):
            plain: Plain = None

        plain = Plain(name="p")

        self.assertIs(Model.from_dict({"plain": plain}).plain, plain)

    def test_from_dict_ignores_non_init_fields(self):
        @dataclass
        class Model(_CamelCaseJson):
            name: str = None
            computed: str = field(default="default", init=False)

        model = Model(name="n")
        model.computed = "changed"

        self.assertEqual(Model.from_dict(model.to_dict()).computed, "default")
