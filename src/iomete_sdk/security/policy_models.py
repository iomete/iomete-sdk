import json
from collections.abc import Mapping
from dataclasses import dataclass, fields, is_dataclass
from enum import Enum
from types import NoneType, UnionType
from typing import Optional, List, Union, get_args, get_origin, get_type_hints


def _camel(name: str) -> str:
    first, *rest = name.split("_")
    return first + "".join(word.capitalize() for word in rest)


def _encode(value):
    if is_dataclass(value):
        return {_camel(f.name): _encode(getattr(value, f.name)) for f in fields(value)}
    if isinstance(value, list):
        return [_encode(item) for item in value]
    return value


def _decode(tp, value):
    if value is None:
        return None
    if get_origin(tp) in (Union, UnionType):
        members = [arg for arg in get_args(tp) if arg is not NoneType]
        if len(members) != 1:
            return value
        tp, = members
    if get_origin(tp) is list and get_args(tp):
        item_tp, = get_args(tp)
        return [_decode(item_tp, item) for item in value]
    if isinstance(tp, type) and issubclass(tp, _CamelCaseJson):
        return tp.from_dict(value)
    if isinstance(tp, type) and issubclass(tp, Enum):
        try:
            return tp(value)
        except ValueError:
            return value
    return value


class _CamelCaseJson:
    def to_dict(self, encode_json=False) -> dict:
        return _encode(self)

    @classmethod
    def from_dict(cls, kvs: dict, *, infer_missing=False):
        if isinstance(kvs, cls):
            return kvs
        if not isinstance(kvs, Mapping):
            raise TypeError(f"{cls.__name__}.from_dict expects a mapping, got {type(kvs).__name__}")
        hints = get_type_hints(cls)
        values = {f.name: kvs[key] for f in fields(cls) if f.init for key in (f.name, _camel(f.name)) if key in kvs}
        return cls(**{name: _decode(hints[name], value) for name, value in values.items()})

    def to_json(self, **kwargs) -> str:
        return json.dumps(self.to_dict(), **kwargs)

    @classmethod
    def from_json(cls, s, *, infer_missing=False, **kwargs):
        return cls.from_dict(json.loads(s, **kwargs))


class ResourceInclusionType(str, Enum):
    INCLUDE = "INCLUDE"
    EXCLUDE = "EXCLUDE"


class PolicyPriority(str, Enum):
    NORMAL = "NORMAL"
    OVERRIDE = "OVERRIDE"


class AccessType(str, Enum):
    ALL = "ALL"
    SELECT = "SELECT"
    UPDATE = "UPDATE"
    CREATE = "CREATE"
    DROP = "DROP"
    ALTER = "ALTER"
    READ = "READ"
    WRITE = "WRITE"
    REFRESH = "REFRESH"
    INSERT = "INSERT"
    DELETE = "DELETE"
    CREATE_DATABASE = "CREATE_DATABASE"
    DROP_DATABASE = "DROP_DATABASE"
    ALTER_DATABASE = "ALTER_DATABASE"


class DataMaskType(str, Enum):
    MASK = "MASK"
    MASK_SHOW_LAST_4 = "MASK_SHOW_LAST_4"
    MASK_SHOW_FIRST_4 = "MASK_SHOW_FIRST_4"
    MASK_HASH = "MASK_HASH"
    MASK_NULL = "MASK_NULL"
    MASK_NONE = "MASK_NONE"
    MASK_DATE_SHOW_YEAR = "MASK_DATE_SHOW_YEAR"
    CUSTOM = "CUSTOM"


@dataclass
class ValidityPeriod(_CamelCaseJson):
    # format: yyyy/MM/dd HH:mm:ss
    start_time: str = None
    # format: yyyy/MM/dd HH:mm:ss
    end_time: str = None
    # example values: "US/Arizona", "Europe/Berlin", "Asia/Tokyo"
    time_zone: str = "Universal"


@dataclass
class AccessPolicyResource(_CamelCaseJson):
    databases: List[str] = None
    databases_inclusion_type: ResourceInclusionType = ResourceInclusionType.INCLUDE
    tables: List[str] = None
    tables_inclusion_type: ResourceInclusionType = ResourceInclusionType.INCLUDE
    columns: List[str] = None
    columns_inclusion_type: ResourceInclusionType = ResourceInclusionType.INCLUDE


@dataclass
class AccessPolicyItem(_CamelCaseJson):
    users: Optional[List[str]] = None
    groups: Optional[List[str]] = None
    roles: Optional[List[str]] = None
    accesses: List[AccessType] = None


@dataclass
class AccessPolicyView(_CamelCaseJson):
    id: Optional[int] = None
    is_enabled: bool = True

    name: str = ""
    description: Optional[str] = None
    validity_period: Optional[ValidityPeriod] = None
    priority: PolicyPriority = PolicyPriority.NORMAL

    resources: List[AccessPolicyResource] = None
    allow_policy_items: Optional[List[AccessPolicyItem]] = None
    allow_exceptions: Optional[List[AccessPolicyItem]] = None
    deny_policy_items: Optional[List[AccessPolicyItem]] = None
    deny_exceptions: Optional[List[AccessPolicyItem]] = None


@dataclass
class DataMaskPolicyResource(_CamelCaseJson):
    database: str = None
    table: str = None
    column: str = None


@dataclass
class DataMaskPolicyItem(_CamelCaseJson):
    data_mask_type: DataMaskType = DataMaskType.MASK
    data_mask_custom_expr: Optional[str] = None
    users: Optional[List[str]] = None
    groups: Optional[List[str]] = None
    roles: Optional[List[str]] = None
    data_mask_condition_expr: Optional[str] = None


@dataclass
class DataMaskPolicyView(_CamelCaseJson):
    id: Optional[int] = None
    is_enabled: bool = True

    name: str = ""
    description: Optional[str] = None
    validity_period: Optional[ValidityPeriod] = None
    priority: PolicyPriority = PolicyPriority.NORMAL

    resources: List[DataMaskPolicyResource] = None
    data_mask_policy_items: List[DataMaskPolicyItem] = None


@dataclass
class RowFilterPolicyItem(_CamelCaseJson):
    filter_expr: str = None
    users: Optional[List[str]] = None
    groups: Optional[List[str]] = None
    roles: Optional[List[str]] = None


@dataclass
class RowFilterPolicyResource(_CamelCaseJson):
    database: str = None
    table: str = None


@dataclass
class RowFilterPolicyView(_CamelCaseJson):
    id: Optional[int] = None
    is_enabled: bool = True

    name: str = ""
    description: Optional[str] = None
    validity_period: Optional[ValidityPeriod] = None
    priority: PolicyPriority = PolicyPriority.NORMAL

    resources: List[RowFilterPolicyResource] = None
    row_filter_policy_items: List[RowFilterPolicyItem] = None
