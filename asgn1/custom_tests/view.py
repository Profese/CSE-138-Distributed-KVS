from provided_tests.utils.containers import ClusterConductor
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.redirect_aware_client import RedirectAwareClient, RedirectAwareFixture
from provided_tests.utils.util import Logger

from custom_tests.primary_backup import _view_for_nodes

DEFAULT_SHARD_NAME = "defaultShard"

async def successful_view_response(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=1) as fx:
        client = fx.clients[0]

        body = { 
            "shard1": [ 
                {"address": "196.168.0.1:8081", "id": 1}, 
                {"address": "196.168.0.2:8081", "id": 2}
            ],
            "shard2": [ {"address": "196.168.0.3:8081", "id": 3} ] 
        }

        r = client.send_view(body)
        assert r.status_code == 200, (
            f"expected put status code to be 200, got {r.status_code}"
        )
        assert r.text == ""

        conductor.dump_all_container_logs(dir)

        # return score/reason
    return True, "ok"

async def rebalance_test(conductor: ClusterConductor, dir, log: Logger):
    with RedirectAwareFixture(conductor, dir, log, node_count=2) as fx:
        client_1 = fx.clients[0]
        client_2 = fx.clients[1]

        conductor.add_shard("shard1", conductor.get_nodes([0]))

        final_view = conductor.get_view()
        final_view.pop("defaultShard")

        print("SENDING VIEW. . .")
        output = await fx.parallel_broadcast_view(final_view)
        print("VIEW SENT")

        r = client_1.put("key1", "value1")

        assert r.status_code == 200, (
            f"2. expected put status code to be 200, got {r.status_code}"
        )

        r = client_1.get("key1")

        assert r.status_code == 200, (
            f"3. expected put status code to be 200, got {r.status_code}"
        )

        assert r.text == "value1", (
            f"4. expected text 'value1' but got {r.text}"
        )

        conductor.remove_node_from_shard("shard1", conductor.get_node(0))

        conductor.add_node_to_shard("shard1", conductor.get_node(1))

        final_view = conductor.get_view()

        final_view.pop(DEFAULT_SHARD_NAME)

        print(f"Here is the final view: {final_view}")

        output = await fx.parallel_broadcast_view(final_view)

        r = client_2.get("key1")

        assert r.status_code == 200, (
            f"6. expected put status code to be 200, got {r.status_code}"
        )

        assert r.text == "value1", (
            f"7. expected text 'value1' but got {r.text}"
        )

        conductor.dump_all_container_logs(dir)

        # return score/reason
    return True, "ok"

async def node_removal_view_change_with_partitions(conductor: ClusterConductor, dir, log: Logger):
    with KVSTestFixture(conductor, dir, log, node_count=3) as fx:
        final_view = conductor.get_view()
        final_view.pop("defaultShard")
        output = await fx.parallel_broadcast_view(final_view) 
        # fx.broadcast_view(conductor.get_view())
        
        conductor.add_shard("shard1", conductor.get_nodes([0, 1])) 
        conductor.add_shard("shard2", conductor.get_nodes([2]))
        
        final_view = conductor.get_view()
        final_view.pop("defaultShard")
        output = await fx.parallel_broadcast_view(final_view)
        # fx.broadcast_view(conductor.get_view())
        
        conductor.partition([0], "p0")
        conductor.partition([1], "p1")
        conductor.partition([2], "p2")
        
        conductor.remove_node_from_shard("shard1", conductor.get_node(0))
        
        for client in fx.clients:
            final_view = conductor.get_view()
            final_view.pop("defaultShard")
            r = client.send_view(final_view, timeout=2)
            assert r.status_code == 200, (
                        f"expected put status code to be 200, got {r.status_code}"
                    )
            
        conductor.dump_all_container_logs(dir)

        # return score/reason
    return True, "ok"

async def ip_change_view_change_with_partitions(conductor: ClusterConductor, dir, log: Logger):
    n = 2
    with KVSTestFixture(conductor, dir, log, node_count=3, sync_time=n) as fx:
        output = fx.broadcast_view(conductor.get_view())
       
        conductor.partition([0], "p0")
        conductor.partition([1], "p1")
       
        # change the ips of the nodes 
        body = { 
            "defaultShard": [ 
                {"address": "196.168.0.1:8081", "id": 0}, 
                {"address": "196.168.0.15:8081", "id": 1},
                {"address": "196.168.0.3:8081", "id": 2} ,
            ],
        }
       
        for client in fx.clients: 
            r = client.send_view(body, timeout=n)
        
            assert r.status_code == 200, (
                        f"expected put status code to be 200, got {r.status_code}"
                    )
            print(f"Here is what the response looks like: {r}")
                
        conductor.dump_all_container_logs(dir)

    return True, "ok"

async def sync_test(conductor: ClusterConductor, dir, log: Logger):
    with RedirectAwareFixture(conductor, dir, log, node_count=2) as fx:
        client_1 = fx.clients[0]
        client_2 = fx.clients[1]

        conductor.add_shard("shard1", conductor.get_nodes([1]))

        init_view = conductor.get_view()

        init_view.pop(DEFAULT_SHARD_NAME)

        print(init_view)

        output = await fx.parallel_broadcast_view(init_view)

        r = client_1.put("key1", "value1")

        assert r.status_code == 200, (
            f"2. expected put status code to be 200, got {r.status_code}"
        )

        r = client_1.get("key1")

        assert r.status_code == 200, (
            f"3. expected put status code to be 200, got {r.status_code}"
        )

        assert r.text == "value1", (
            f"4. expected text 'value1' but got {r.text}"
        )

        conductor.add_node_to_shard("shard1", conductor.get_node(0))

        final_view = conductor.get_view()

        final_view.pop(DEFAULT_SHARD_NAME)

        print(f"Here is the final view: {final_view}")

        output = await fx.parallel_broadcast_view(final_view)

        r = client_2.get("key1")

        assert r.status_code == 200, (
            f"6. expected put status code to be 200, got {r.status_code}"
        )

        assert r.text == "value1", (
            f"7. expected text 'value1' but got {r.text}"
        )

        conductor.dump_all_container_logs(dir)

async def leader_sync_test(conductor: ClusterConductor, dir, log: Logger):
    with RedirectAwareFixture(conductor, dir, log, node_count=8) as fx:
        client_1 = fx.clients[0]
        client_2 = fx.clients[1]

        #shard1 = 57
        conductor.add_shard("shard1", conductor.get_nodes([0,1,2,3]))

        init_view = conductor.get_view()

        init_view.pop(DEFAULT_SHARD_NAME)

        print(init_view)

        fx.broadcast_view(init_view)

        r = client_1.put("bppppp", "value1")

        assert r.status_code == 200, (
            f"2. expected put status code to be 200, got {r.status_code}"
        )

        r = client_1.get("key1")

        assert r.status_code == 200, (
            f"3. expected put status code to be 200, got {r.status_code}"
        )

        assert r.text == "value1", (
            f"4. expected text 'value1' but got {r.text}"
        )

        #shard2 = 43
        conductor.add_shard("shard2", conductor.get_nodes([4,5,6,7]))

        final_view = conductor.get_view()

        final_view.pop(DEFAULT_SHARD_NAME)

        print(f"Here is the final view: {final_view}")

        fx.broadcast_view(final_view)

        r = client_2.get("bppppp")

        assert r.status_code == 200, (
            f"6. expected put status code to be 200, got {r.status_code}"
        )

        assert r.text == "value1", (
            f"7. expected text 'value1' but got {r.text}"
        )

        conductor.dump_all_container_logs(dir)


        # return score/reason
    return True, "ok"
