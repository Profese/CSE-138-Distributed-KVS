from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture, KVSClient, DEFAULT_TIMEOUT
from provided_tests.utils.util import Logger
import requests

class RedirectAwareClient(KVSClient):
    """
    Wraps KVSClient to translate 307 redirect locations from internal Docker
    network addresses to localhost external ports before following them.
    """

    def __init__(self, base_url: str, conductor: ClusterConductor):
        super().__init__(base_url)
        self.conductor = conductor
        self.last_transfer = ""
    
    def get_redirect(self) -> str:
        return self.last_transfer

    def _resolve(self, url: str) -> str:
        for node in self.conductor.nodes:
            internal = f"http://{node.ip}:{node.port}"
            if url.startswith(internal):
                return url.replace(internal, node.external_endpoint(), 1)
        return url

    def get(self, key: str, timeout: float = DEFAULT_TIMEOUT) -> requests.Response:
        if not key:
            raise ValueError("key cannot be empty")
        try:
            r = requests.get(
                f"{self.base_url}/data/{key}",
                timeout=timeout,
                allow_redirects=False,
            )
            if r.status_code == 307:
                self.last_transfer = key
                r = requests.get(self._resolve(r.headers["Location"]), timeout=timeout)
            return r
        except requests.exceptions.Timeout:
            r = requests.Response()
            r.status_code = 407
            return r

    def put(self, key: str, value: str, timeout: float = DEFAULT_TIMEOUT) -> requests.Response:
        if not key:
            raise ValueError("key cannot be empty")
        self.keys_edited.add(key)
        try:
            r = requests.put(
                f"{self.base_url}/data/{key}",
                data=value,
                headers={"Content-Type": "text/plain"},
                timeout=timeout,
                allow_redirects=False,
            )
            if r.status_code == 307:
                self.last_transfer = key
                r = requests.put(
                    self._resolve(r.headers["Location"]),
                    data=value,
                    headers={"Content-Type": "text/plain"},
                    timeout=timeout,
                )
            return r
        except requests.exceptions.Timeout:
            r = requests.Response()
            r.status_code = 407
            return r

class RedirectAwareFixture(KVSTestFixture):
    def spawn_cluster(self):
        super().spawn_cluster()  # spawns normally, pings all nodes
        # replace plain KVSClients with redirect-aware ones
        self.clients = [
            RedirectAwareClient(self.conductor.node_external_endpoint(i), self.conductor)
            for i in range(self.node_count)
        ]


def _view_for_nodes(conductor: ClusterConductor, node_ids: list[int]) -> dict:
    return {
        "defaultShard": [
            conductor.nodes[node_id].get_view()
            for node_id in node_ids
        ]
    }


async def get_acks_despite_fully_partitioned_server(
    conductor: ClusterConductor,
    dir,
    log: Logger,
):
    with RedirectAwareFixture(conductor, dir, log, node_count=4, sync_time=1) as fx:
        log("\n> TEST NEW LOWEST-ID NODE RECEIVES EXISTING STORAGE")

        old_view = _view_for_nodes(conductor, [0, 1, 2, 3])
        fx.broadcast_view(old_view)

        r = fx.clients[0].put("shared", "old leader value")
        assert r.status_code == 200, (
            f"expected PUT through old leader node 1 to be 200, got {r.status_code}"
        )

        conductor.partition([0], "p0")
        conductor.partition([1], "p1")
        conductor.partition([2], "p2")
        conductor.partition([3], "p3")

        new_view = _view_for_nodes(conductor, [0, 1, 2, 3])
        fx.broadcast_view(new_view)

        for i in range(4):
            r = fx.clients[i].get("shared")
            assert r.status_code == 200, (
                "expected new lowest-ID leader node 0 to have existing storage after "
                f"view change, got {r.status_code}"
            )
            assert r.text == "old leader value", (
                f"expected replicated value from new leader node 0, got {r.text!r}"
            )

            if i > 0:
                assert fx.clients[i].get_redirect() == "shared", (
                    f"expected 307 redirect, redirect pointed to {fx.get_redirect()}"
                )

    return True, "ok"

async def strong_consistency_maintained(
    conductor: ClusterConductor,
    dir,
    log: Logger,
):
    with RedirectAwareFixture(conductor, dir, log, node_count=4, sync_time=1) as fx:
        log("\n> TEST NEW LOWEST-ID NODE RECEIVES EXISTING STORAGE")

        r = fx.clients[0].put("shared", "old leader value")
        assert r.status_code == 500, (
            f"expected PUT through old leader node 1 to be 500, got {r.status_code}"
        )

        old_view = _view_for_nodes(conductor, [0, 1, 2, 3])
        fx.broadcast_view(old_view)

        r = fx.clients[0].put("shared", "old leader value")
        assert r.status_code == 200, (
            f"expected PUT through old leader node 1 to be 200, got {r.status_code}"
        )

        conductor.partition([0], "p0")
        conductor.partition([1], "p1")
        conductor.partition([2], "p2")
        conductor.partition([3], "p3")

        new_view = _view_for_nodes(conductor, [0, 1, 2, 3])
        fx.broadcast_view(new_view)

        for i in range(4):
            r = fx.clients[i].get("shared")
            assert r.status_code == 200, (
                "expected new lowest-ID leader node 0 to have existing storage after "
                f"view change, got {r.status_code}"
            )
            assert r.text == "old leader value", (
                f"expected replicated value from new leader node 0, got {r.text!r}"
            )

            if i > 0:
                assert fx.clients[i].get_redirect() == "shared", (
                    f"expected redirected value to be shared, instead got {fx.clients[i].get_redirect()}"
                )
        
        conductor.partition([0,1,2,3], conductor.base_net_name)

        old_view = _view_for_nodes(conductor, [1, 2])
        fx.broadcast_view(old_view)

        fx.sleep_for_sync()

        r = fx.clients[0].put("testing", "old leader value")
        assert r.status_code == 200, (
            f"expected PUT through old leader node 1 to be 200, got {r.status_code}"
        )

        r = fx.clients[0].get("testing")
        assert r.status_code == 200, (
            f"expected PUT through old leader node 1 to be 200, got {r.status_code}"
        )

        assert r.text == "old leader value", (
            f"expected PUT through old leader node 1 to be 200, got {r.status_code}"
        )

        assert fx.clients[0].get_redirect() == "testing", (
            f"expected redirected value to be testing, instead got {fx.clients[0].get_redirect()}"
        )

        old_view = _view_for_nodes(conductor, [1, 2, 3])
        fx.broadcast_view(old_view)

        fx.sleep_for_sync()

        old_view = _view_for_nodes(conductor, [3])
        fx.broadcast_view(old_view)

        r = fx.clients[3].get("testing")
        assert r.status_code == 200, (
            f"expected PUT through old leader node 1 to be 200, got {r.status_code}"
        )

        assert r.text == "old leader value", (
            f"expected PUT through old leader node 1 to be 200, got {r.status_code}"
        )

    return True, "ok"
