# -*- coding: utf-8 -*-
from typing import Any, Dict, List, Optional

class MachineGroupDetail(object):
    group_name: Optional[str]
    machine_type: Optional[str]
    machine_list: Optional[List[str]]
    group_type: str
    group_attribute: Optional[Dict[str, Any]]
    create_time: Optional[int]
    last_modify_time: Optional[int]

    def __init__(self, group_name: Optional[str] = ..., machine_type: Optional[str] = ..., machine_list: Optional[List[str]] = ..., group_type: str = ..., group_attribute: Optional[Dict[str, Any]] = ...) -> None: ...
    def to_json(self) -> Any: ...
    def from_json(self, json_value: Any) -> None: ...

class MachineStatus(object):
    def __init__(self, ip: str, machine_unique_id: str, user_defined_id: str, heartbeat_time: int, binary: Any = ...) -> None: ...
    def log_print(self) -> None: ...
