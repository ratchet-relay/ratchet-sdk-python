"""The admin services of a client."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .acls import AclsImpl
from .topics import TopicsImpl

if TYPE_CHECKING:
    from ..client import Client


class AdminImpl:
    __slots__ = ("_client",)

    def __init__(self, client: Client) -> None:
        self._client = client

    @property
    def topics(self) -> TopicsImpl:
        return TopicsImpl(self._client)

    @property
    def acls(self) -> AclsImpl:
        return AclsImpl(self._client)
