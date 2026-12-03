# -*- coding: utf-8 -*-
from typing import Any, Dict

from .logresponse import LogResponse

class GetCursorResponse(LogResponse):
    cursor: str

    def __init__(self, resp: Dict[str, Any], header: Dict[str, Any]) -> None: ...
    def get_cursor(self) -> str: ...
    def log_print(self) -> None: ...
