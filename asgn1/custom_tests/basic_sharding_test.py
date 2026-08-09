from provided_tests.utils.containers import ClusterConductor, ClusterNode
from provided_tests.utils.kvs_api import KVSTestFixture
from provided_tests.utils.util import Logger
from provided_tests.utils.redirect_aware_client import RedirectAwareClient, RedirectAwareFixture
import random
import string

NUM_NODES = 9
NUM_KEYS = 30
FIRST_VIEW_NODES = 3
SECOND_VIEW_NODES = 5
DEFAULT_SHARD_NAME = "defaultShard"

async def basic_sharding_test(conductor: ClusterConductor, dir, log: Logger):
    with RedirectAwareFixture(conductor, dir, log, node_count=NUM_NODES) as fx:
        shard1 = conductor.get_nodes([0,1,2])
        conductor.add_shard("shard1", shard1)

        shard2 = conductor.get_nodes([3,4])
        conductor.add_shard("shard2", shard2)

        view1 = conductor.get_view()
        view1.pop(DEFAULT_SHARD_NAME)

        output = await fx.parallel_broadcast_view(view1)

        strings = []
        length = 5
        for i in range(NUM_KEYS):
            random_string1 = ''.join(random.choices(string.ascii_letters + string.digits, k=length))
            random_string2 = ''.join(random.choices(string.ascii_letters + string.digits, k=length))
            strings.append((random_string1, random_string2))
        print(f"Here is what the list of strings looks like: {strings}")

        avaliable_indices = [i for i in range(NUM_KEYS)]
        
        for i in range(NUM_KEYS):
            new = random.randint(0,len(avaliable_indices) - 1)
            node = random.randint(0,4)

            r = fx.clients[node].put(strings[avaliable_indices[new]][0], strings[avaliable_indices[new]][1])
            assert r.status_code == 200, (
                f'''
                expected PUT through old leader node 1 to be 200, got {r.status_code}. Relevant data: iter: {i}, {strings[avaliable_indices[new]][0]}, {strings[avaliable_indices[new]][1]}
                \n got {r.status_code}, type: {type(r.status_code)}, repr: {repr(r.status_code)}
                '''
            )
            avaliable_indices.pop(new)
        
        conductor.remove_node_from_shard("shard1", shard1[2])

        conductor.add_node_to_shard("shard2", conductor.get_node(5))

        shard3 = conductor.get_nodes([2,6,7])
        conductor.add_shard("shard3", shard3)

        view2 = conductor.get_view()
        view2.pop(DEFAULT_SHARD_NAME)

        output = await fx.parallel_broadcast_view(view2)
        
        avaliable_indices = [i for i in range(NUM_KEYS)]
        
        for i in range(5):
            new = random.randint(0,len(avaliable_indices) - 1)
            node = random.randint(0,4)

            r = fx.clients[node].get(strings[avaliable_indices[new]][0])
            assert r.status_code == 200, (
                f'''
                expected GET through old leader node 1 to be 200, got {r.status_code}. Relevant data: iter: {i}, {strings[avaliable_indices[new]][0]}, {strings[avaliable_indices[new]][1]}
                \n got {r.status_code}, type: {type(r.status_code)}, repr: {repr(r.status_code)}
                '''
            )

            assert r.text == strings[avaliable_indices[new]][1], (
                f"expected GET text to be {strings[avaliable_indices[new]][0]} for key {strings[avaliable_indices[new]][0]} on iter {i}, got {r.text}"
            )
            avaliable_indices.pop(new)

        conductor.dump_all_container_logs(dir)

        # return score/reason
    return True, "ok"

async def sharding_stress_test(conductor: ClusterConductor, dir, log: Logger):
    with RedirectAwareFixture(conductor, dir, log, node_count=9) as fx:
        timeout = 5
        
        # conductor.remove_shard("defaultShard") 
        conductor.add_shard("shard1", conductor.get_nodes([0, 1, 2]))
        conductor.add_shard("shard2", conductor.get_nodes([3, 4, 5]))
        conductor.add_shard("shard3", conductor.get_nodes([6, 7, 8]))

        final_view = conductor.get_view()
        final_view.pop("defaultShard")

        fx.broadcast_view(conductor.get_view())
        d = {}
        
        for _ in range(1000):
            key = str(random.randint(0, 10000))
            val = str(random.randint(0, 10000))
           
            d[key] = val
            
            client_ind = random.randint(0, 8)
            client = fx.clients[client_ind]
            
            client.put(key, val)
            
        conductor.remove_node_from_shard("shard1", conductor.get_node(0))
        conductor.remove_node_from_shard("shard1", conductor.get_node(2))
        conductor.remove_node_from_shard("shard2", conductor.get_node(3))
        conductor.remove_node_from_shard("shard3", conductor.get_node(6))
        
        for client in fx.clients:
            final_view = conductor.get_view()
            final_view.pop("defaultShard")
            r = client.send_view(final_view, timeout=timeout)
            assert r.status_code == 200, (
                f"expected put status code to be 200, got {r.status_code}"
            )
            # assert r.text == "", f"Value for text should be empty but got {r.text} instead"
           
        for key, val in d.items():
            client_ind = random.randint(0, 8)
            client = fx.clients[client_ind]
            
            r = client.get(key)
            assert r.status_code == 200, f"Expected 200, got {r.status_code}"
            assert val == r.text, f"Value for {key} should be {val}, received {r.text} instead"
            
        conductor.remove_shard("shard2")
        final_view = conductor.get_view()
        final_view.pop("defaultShard")
        for client in fx.clients:
            r = client.send_view(final_view, timeout=timeout)
            assert r.status_code == 200, (
                f"expected put status code to be 200, got {r.status_code}"
            )
            # assert r.text == "", f"Value for text should be empty but got {r} instead"
            
        for key, val in d.items():
            client_ind = random.randint(0, 8)
            client = fx.clients[client_ind]
            
            r = client.get(key)
            assert r.status_code == 200, f"Expected 200, got {r.status_code}"
            assert val == r.text, f"Value for {key} should be {val}, received {r.text} instead"  
            

        conductor.dump_all_container_logs(dir)

        # return score/reason
    return True, "ok"
