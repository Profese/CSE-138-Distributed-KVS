from __future__ import annotations

import base64
import json

from pydantic import BaseModel, RootModel, ConfigDict

class Address(BaseModel):
    model_config = ConfigDict(frozen=True)
    address: str
    id: int
    
class ViewInput(RootModel):
    root: dict[str, list[Address]] = {}

    def __getitem__(self, shard: str) -> list[Address]:
        return self.root[shard]

    def __setitem__(self, shard: str, addresses: list[Address]):
        self.root[shard] = addresses
    
    def __contains__(self, shard: str) -> bool:
        return shard in self.root

    def items(self):
        return self.root.items()


class NodeStorage(BaseModel):
    storage: dict[str, str]

class CompelledSyncRequest(BaseModel):
    recipient: Address
