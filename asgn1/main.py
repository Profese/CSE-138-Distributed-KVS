from fastapi import FastAPI, Request, Response, HTTPException, Body, APIRouter, responses, Cookie, Header
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
import logging
import re
from schemas import ViewInput, NodeStorage, CompelledSyncRequest, Address
import uvicorn
import os
from typing import Annotated
import requests
import hashlib
import json
import threading
import math
# from vc import VectorClock, unpack


# Reuse Uvicorn's configured logger so app-level INFO logs are emitted
# alongside the server/access logs captured by the test harness.
logger = logging.getLogger("uvicorn.error")
pattern = re.compile("[0-9a-zA-Z-]{0,128}")
n_env = os.getenv("N", 10)
id_env = os.getenv("NODE_IDENTIFIER", 0)

class Server:
    def __init__(self, n, id):
        self.n = float(n)
        self.id = int(id)
        logger.info(f"{self.n=}, {self.id=}") 
        
        self.phonebook = ViewInput()
        self.circle: dict[int, str] = {}
        self.storage: dict[str, str] = {}
        self.can_sync = True
        self.prev_shard = ""
        self._sync_event = threading.Event()
        self._sync_event.set()
        
        self.router = APIRouter()
        self.router.add_api_route("/ping", self.ping, methods=["GET"])
        self.router.add_api_route("/view", self.view, methods=["PUT"])
        self.router.add_api_route("/sync", self.sync, methods=["POST"])
        self.router.add_api_route("/data/{key}", self.update_dict, methods=["PUT"])
        self.router.add_api_route("/override/{key}", self.put_override, methods=["PUT"])
        self.router.add_api_route("/data/{key}", self.get_dict, methods=["GET"], response_class=responses.PlainTextResponse)
        self.router.add_api_route("/update_view", self.update_view, methods=["POST"])
 
    def getHash(self, key: str, num_shards: int, isKey: bool = False):
        k = int(hashlib.sha256(key.encode('utf-8')).hexdigest(), 16)

        if isKey:
            return k % 2**num_shards
        
        i = 0

        while True:
            output = k % 2**num_shards
            if output not in self.circle:
                return output
            k = int(hashlib.sha256((f"{key}.{i}").encode('utf-8')).hexdigest(), 16)
            i += 1
    
    def findSubsequentShard(self, key: str, num_shards: int)->str:
        key_hash = self.getHash(key, num_shards, True)
        sorted_view = sorted(self.circle.items())
        for shard_hash, shard in sorted_view:
            if key_hash > shard_hash:
                continue
            logger.info(f"Here is the returned shard ({shard}) for the given key ({key})")
            return shard.split(".")[0]
       
        # if key hash is greater than all shard hashes, then subsequent hash is the first shard in the circle 
        return sorted_view[0][1].split(".")[0]
        
    def isLeader(self, shard: str):
        if shard not in self.phonebook:
            return False
        leader_node = min(self.phonebook.root[shard], key=lambda addr: addr.id)
        logger.info(f"This is what I see on my end:{leader_node} and myself {self.id}")
        return self.id == leader_node.id
     
    def ping(self):
        return Response(status_code=200)
    
    def sync(self, data: NodeStorage):
        self.storage = data.storage
        return Response(status_code=200)
    
    def shard_to_id_mapping(self, view: ViewInput) -> dict[str, list[int]]:
        d = {}
        for shard, nodes in view.root.items():
            d[shard] = {node.id for node in nodes}
            
        return d

    def update_view(self, view: ViewInput):
        """
        Create my new circle based on the incoming view.
        """
        for shard, _ in view.root.items():
                pos = self.getHash(shard, len(view.root))
                logger.info(f"Adding {shard} to circle at position {pos}")
                self.circle[pos] = shard
            
        self.phonebook = view

        return Response(status_code=200)
    
    def view(self, view: ViewInput):
        logger.info(f"Received view {view}")

        self._sync_event.clear()
        
        self.circle = {}

        all_old_nodes: set[Address] = set()
        all_new_nodes: set[Address] = set()

        avoid_sync = False

        num_shards = len(view.root)

        # Idea: Find a reasonable amount of total "nodes" occupying the hash circle such that it grows at a similar rate as 2^n
        # but does not flood the total amount of avaliable space in the hash circle (reduces num entries)
        #
        # 1.75^n was chosen simply because it grows at a similar rate as 2^n, the below math is to find the number of nodes
        # meant to represent the shard in the hash circle
        if num_shards > 0:
            num_vnode_nodes = max((math.floor(((1.75) ** num_shards - 1e-12) / num_shards)) - 1, 0)
        else:
            num_vnode_nodes = 0
            
        for shard, nodes in self.phonebook.root.items():
            all_old_nodes |= set(nodes)
            
        # if my shard is gone from the view, i need to send my keys to everyone
        if self.prev_shard not in view:
            should_sync = True
        else:
            should_sync = False
            
        avoid_sync = True
        if set(view.root.keys()) != set(self.phonebook.root.keys()):
            avoid_sync = False
        
        # Build new circle.
        for shard, shard_addresses in view.root.items():
            pos = self.getHash(shard, len(view.root))
            logger.info(f"Adding {shard} to circle at position {pos}")
            self.circle[pos] = shard

            for i in range(num_vnode_nodes):
                new_vnode_name = shard + "." + str(i)
                pos = self.getHash(new_vnode_name, num_shards)
                self.circle[pos] = new_vnode_name
            
            shard_contains_self = False
            for addr in shard_addresses:
                if self.id == addr.id:
                    shard_contains_self = True
                    break
            
            all_new_nodes |= set(shard_addresses)

            # build list of nodes that were in previous view
            # if self.prev_shard != "" and self.prev_shard in view.root:
                # old_nodes = old_nodes | {x for x in shard_addresses if x in self.phonebook[self.prev_shard]}
            
            if shard_contains_self:
                self.prev_shard = shard
            
            # if any shard membership changes --> we have to sync
            if {x.id for x in shard_addresses} != {x.id for x in self.phonebook.root.get(self.prev_shard, [])}:
                avoid_sync = False

        shard_continuous_nodes = all_old_nodes & set(view.root.get(self.prev_shard, []))
        logger.info(f"Nodes that were part of old view and still exist: {shard_continuous_nodes}")
        
        if len(shard_continuous_nodes) == 0:
            should_sync = True
        elif should_sync is False:
            should_sync = min({x.id for x in shard_continuous_nodes}, default=-1) == self.id
            
        logger.info(f"Should I lead sync? {should_sync}")

        if should_sync and not avoid_sync:
            logger.info(f"My prev shard is {self.prev_shard}")
            new_nodes = set(view.root.get(self.prev_shard, [])) - set(self.phonebook.root.get(self.prev_shard, []))
            for n in new_nodes:
                if n.id == self.id:
                    continue
                
                response = requests.post(f"http://{n.address}/sync", json={'storage': self.storage})
                if response.status_code != 200:
                    raise RuntimeError(f"Didn't receive 200 response from {n.id=} on POST")
        
        self._sync_event.set()
        
        logger.info(f"Circle after view: {self.circle}")
        # Gather shards I was previously leader of 
        previously_led = [shard for shard in self.phonebook.root.keys() if self.isLeader(shard)]

        logger.info(f"I was the leader of the following shards: {previously_led}")

        # logger.info("Updating view...")
        self.phonebook = view

        if should_sync and not avoid_sync:
            logger.info(f" - I'm the previous leader of the old {self.prev_shard}, balancing...")
            self.leader_rebalance_storage(self.prev_shard, view)

        logger.info(f"I am now leading the following shards: {[shard for shard in self.phonebook.root.keys() if self.isLeader(shard)]}")

        logger.info("View change complete.")

        return Response(status_code=200)
    
    def leader_rebalance_storage(self, shard: str, old_view: ViewInput):
        """
        Meant to be called by a leader node, moves keys to appropriate new shards.
        Should be called after internal view has been updated.
        """
        for k, v in list(self.storage.items()):
            # Circle updated, find new shard.
            new_shard = self.findSubsequentShard(k, len(self.phonebook.root))

            logger.info(f" - {k} now belongs in {new_shard}")

            
            if new_shard != shard:
                new_leader = min(
                    self.phonebook.root[new_shard],
                    key=lambda addr: addr.id
                )
                logger.info(f"   - {k} no longer belongs in {shard}, so it must move to {new_shard} (new shard leader: {new_leader})")
                logger.info(f"   - Sending put...")
                response = requests.put(f"http://{new_leader.address}/override/{k}",
                                        data=v, headers={"shard": new_shard})
                if response.status_code != 200:
                    raise RuntimeError(f"Didn't receive 200 response from {new_leader.id=} on POST")
                del self.storage[k]
            else:
                # The shard still belongs here and we're still the leader.
                logger.info(f"   - {k} still belongs in {shard}, so it can stay.")
            logger.info(f"Self.storage: {self.storage}")
        # TODO: Sync with replicas after keys have been moved.

    def put_override(self, key: str, value: str = Body(None), shard: Annotated[str, Header()] = ""):
        logger.info(f"Processing PUT_OVERRIDE request. {key=}, {value=}")
        # logger.info(f"Here is my view: {self.phonebook}")
        # logger.info(f"Am I the current leader: {self.isLeader()}")
        # logger.info(f"Put request {'FROM' if from_leader else 'NOT FROM'} leader")

        self._sync_event.wait()
       
        match = pattern.match(key)

        if not match:
            return Response(status_code=400)
        
        if len(self.phonebook.root) == 0:
            return Response(status_code=500)
        
        if value is None:
            value = ""
        
        if shard == "":
            return Response(status_code=500)
        
        if self.isLeader(shard):
            logger.info(f"PUT request from client and I am leader. Sending to backups") 
            for node in self.phonebook.root[shard]:
                if node.id == self.id:
                    continue

                logger.info(f"Forwarding PUT request to {node.id=}, {node.address=}")
                response = requests.put(f"http://{node.address}/override/{key}", data=value, headers={"shard": shard})
                logger.info(f"Forwarded PUT from {node.id=}: {response}")
                
                if response.status_code != 200:
                    raise RuntimeError(f"Didn't receive 200 response from {node.id=} on PUT")
           
        # commit value 
        self.storage[key] = value
        
        return Response(status_code=200)

    def update_dict(self, key: str, value: str = Body(None),
                    from_leader: Annotated[bool | None, Header()] = None):
        logger.info(f"Processing PUT request. {key=}, {value=}")
        # logger.info(f"Here is my view: {self.phonebook}")
        # logger.info(f"Am I the current leader: {self.isLeader()}")
        # logger.info(f"Put request {'FROM' if from_leader else 'NOT FROM'} leader")
         
       
        match = pattern.match(key)

        if not match:
            return Response(status_code=400)
        
        if len(self.phonebook.root) == 0:
            return Response(status_code=500)
        
        if value is None:
            value = ""
            
        shard = self.findSubsequentShard(key, len(self.phonebook.root))
        logger.info(f"Proper shard for this PUT is {shard}")
        
        # logger.info(f"My ID is {self.id}")
        # logger.info(f"I am {"NOT IN" if self.id not in (node.id for node in self.phonebook.root[shard]) else "IN"} that shard.")
        # logger.info(f"I am{"" if self.isLeader(shard) else " NOT"} the leader of my shard.")
        
        # if (this node is not in the correct shard) OR (from client and we are not leader) --> redirect
        if self.id not in (node.id for node in self.phonebook.root[shard]) or \
            (not from_leader and not self.isLeader(shard)):
            logger.info(f"Redirecting to the leader of the proper shard")
            
            response = Response(status_code=307)
            leader_addr = min(self.phonebook.root[shard], key=lambda addr: addr.id)
            response.headers["Location"] = f"http://{leader_addr.address}/data/{key}"
            
            return response
        
        # write is coming from leader --> write
        if from_leader:
            logger.info(f"PUT request from leader for {key=}")
            self.storage[key] = value
            return Response(status_code=200)
            
   
        # write is coming from client AND we are leader --> forward, get ACKs, commit
        logger.info(f"PUT request from client and I am leader. Sending to backups") 
        for node in self.phonebook.root[shard]:
            if node.id == self.id:
                continue

            logger.info(f"Forwarding PUT request to {node.id=}, {node.address=}")
            response = requests.put(f"http://{node.address}/data/{key}", data=value, headers={
                "from-leader": "true",
            })
            logger.info(f"Forwarded PUT from {node.id=}: {response}")
            
            if response.status_code != 200:
                raise RuntimeError(f"Didn't receive 200 response from {node.id=} on PUT")
           
        # commit value 
        self.storage[key] = value
        
        return Response(status_code=200)


    def get_dict(self, key: str):
        logger.info(f"Processing GET request. {key=}")
        logger.info(f"Here is my view: {self.phonebook}")
        
        shard = self.findSubsequentShard(key, len(self.phonebook.root))
        logger.info(f"Proper shard for this GET is {shard}")
        
        match = re.match(pattern, key)
        
        if not match:
            return Response(status_code=400)
        if len(self.phonebook.root[shard]) == 0:
            return Response(status_code=500)
        
        # if we are not in the right shard or we are not leader
        if (self.id not in (node.id for node in self.phonebook.root[shard])) or not self.isLeader(shard):
            logger.info("Redirecting to leader")
            response = Response(status_code=307)
            leader_addr = min(self.phonebook.root[shard], key=lambda addr: addr.id)
            response.headers["Location"] = f"http://{leader_addr.address}/data/{key}"
            return response
        
        # Perform GET
        if key not in self.storage:
            return Response(status_code=404)

        logger.info(f"self.storage: {self.storage}")
        logger.info(f"self.storage.key: {self.storage[key]}")
        
        response = Response(status_code=200, content=self.storage[key])
        return response
        
app = FastAPI()
server = Server(n=n_env, id=id_env)

app.include_router(server.router)
     
@app.exception_handler(RequestValidationError)
async def validation_exception_handler(
    request: Request,
    exc: RequestValidationError
):
    logger.warning(
        "Validation error on %s %s: %s",
        request.method,
        request.url.path,
        exc.errors(),
    )

    return JSONResponse(
        status_code=422,
        content={"detail": exc.errors()},
    )


def main():
    uvicorn.run(app, host="0.0.0.0", port=8081)


if __name__ == "__main__":
    main()
