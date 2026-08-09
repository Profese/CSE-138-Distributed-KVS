from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.util import Logger
from provided_tests.utils.kvs_multi_client import KVSMultiClient
from .client_calls_partitioned_node import RedirectAwareFixture


def _view_for_nodes(conductor: ClusterConductor, node_ids: list[int]) -> dict:
    return {
        "defaultShard": [
            conductor.nodes[node_id].get_view()
            for node_id in node_ids
        ]
    }

async def replica_get(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        client = KVSMultiClient(conductor)

        fx.broadcast_view(conductor.get_view())

        # 1. Write to Primary, Get from Replica
        r = client.put(0, "key1", "value1")

        r = client.get(1, "key1")
        assert r.status_code == 200, (
            f"expected get status code to be 200, got {r.status_code}"
        )
        assert r.text == "value1"

        # 2. Write to Replica, Get from Replica
        r = client.put(2, "key2", "value2")

        r= client.get(1, "key2")
        assert r.status_code == 200, (
            f"expected get status code to be 200, got {r.status_code}"
        )
        assert r.text == "value2"

        conductor.dump_all_container_logs(dir)

        # return score/reason
    return True, "ok"

async def new_lowest_id_node_receives_existing_storage(
    conductor: ClusterConductor,
    dir,
    log: Logger,
):
    with KVSTestFixture(conductor, dir, log, node_count=4, sync_time=1) as fx:
        log("\n> TEST NEW LOWEST-ID NODE RECEIVES EXISTING STORAGE")

        old_view = _view_for_nodes(conductor, [1, 2, 3])
        fx.broadcast_view(old_view)

        r = fx.clients[1].put("shared", "old leader value")
        assert r.status_code == 200, (
            f"expected PUT through old leader node 1 to be 200, got {r.status_code}"
        )

        new_view = _view_for_nodes(conductor, [0, 1, 2, 3])
        fx.broadcast_view(new_view)

        r = fx.clients[0].get("shared")
        assert r.status_code == 200, (
            "expected new lowest-ID leader node 0 to have existing storage after "
            f"view change, got {r.status_code}"
        )
        assert r.text == "old leader value", (
            f"expected replicated value from new leader node 0, got {r.text!r}"
        )

    return True, "ok"


async def drop_old_leader_sync(conductor: ClusterConductor, dir, log: Logger):
    with RedirectAwareFixture(conductor, dir, log, node_count=4) as fx:
        # old view: {1, 2, 3}
        old_view = _view_for_nodes(conductor, [1, 2, 3])
        fx.broadcast_view(old_view)
        client = fx.clients[2]
        
        client.put("x", "1")
        
        r = client.get("x")
        assert r.status_code == 200, (
            f"expected status code 200, got {r.status_code}"
        )
        assert r.text == "1", (
            f"expected value of x to be 1, got {r.text}"
        )
       
        # new view: {0, 2, 3}. 2 should initiate sync 
        conductor.remove_node_from_shard("defaultShard", conductor.get_node(1))
        conductor.add_node_to_shard("defaultShard", conductor.get_node(0))
        
        old_view = _view_for_nodes(conductor, [0, 2, 3])
        fx.broadcast_view(old_view)
        
        r = client.get("x")
        assert r.status_code == 200, (
            f"expected status code 200, got {r.status_code}"
        )
        assert r.text == "1", (
            f"expected value of x to be 1, got {r.text}"
        ) 
        
        conductor.dump_all_container_logs(dir)

        # return score/reason
    return True, "ok"
