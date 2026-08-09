## Dependencies

We use FastAPI to set up our HTTP server and handle all of the HTTP requests. hashlib's SHA-256 implementation was used for hashing of data and nodes.

Everything else is done using standard libraries.

## Updating Nodes

Nodes are synchronized with the lowest id leftover member of a shard. For example, take the following view change:

```
old view: {shard1: [1, 2, 3]}
new view: {shard1: [0, 2]}
```

Although node 1 was the lowest id node in the old view, it no longer exists in the current view. Our implementation takes the lowest id node that was in the old view, in this case node 2. Node 2 will now send its storage to all the other nodes in its shard to ensure durability. New shard members are sent the storage of the leftover node via the `\sync` endpoint, which replicates the storage from the survivor to the new member.

After ensuring durability within a shard, we deal with new shards that have been created. The leader of each shard scans through all of its keys. If any key should now belong to a different shard (as described in Mapping Data to Shards), we send that key over to the leader (the lowest id member) of that new shard.

## Mapping Data to Shards / Consistent Hashing

We used consistent hashing to map data to shards. On a view change, we create a circle attribute that we store in the server. This is implemented as a sorted dictionary of type `dict[int, str]` where the keys are the position in the circle, and the values are the shard names.

To determine the position of a shard in the circle, we use the `getHash` function. This function hashes the input string using the `sha256` algorithm. It then takes the modulo of that hash and `2^n`, where n is the number of shards in the view. That modulo becomes the position of the shard in the circle.

After hashing all the shards, we can map specific keys to shards. The `findSubsequentShard` function handles finding the shard where a given key belongs. It follows the same hashing and modulo procedure as we do with shards. Then, the first shard whose position is greater than it after sorting all shard positions. If no such shard exists, then the key belongs to the first shard in the circle. Because our circle is implemented as a sorted dict with the positions as keys, we simply iterate through all the listed keys in the dictionary to loop through the circle.

### Virtual Nodes

To improve our implementation, each shard also generates virtual nodes (original shard name appended with `.x` where `x` is some integer representing the virtual node number) on the circle which redirect key store traffic to the "real" shard. This has the benefit of having our keys be more evenly distributed among our shards. To decide on the number of virtual nodes each shard would obtain, we use the following equation: `max((math.floor(((1.75) ** num_shards - 1e-12) / num_shards)) - 1, 0)`. The idea is to use a function similar in growth to the hash circle, since in order to promote uniformity in shard ownership of the hash circle, the number of virtual nodes should scale with the size of the hash ring. We landed on the number 1.75^n because it also scales exponentially like the hash circle, however it will always be smaller than the number of spaces in the hash circle. The additional math is done to find the number of virtual nodes each shard got.

During a view change, we add the virtual nodes to the circle in the same way that we add real nodes for each shard.`findSubsequentShard` handles virtual nodes by trimming of the appended virtual node indicator to get the original name of the "real" shard, directing traffic there.

## Server Architecture

Our server is implemented in our main.py file. There are schemas used for type-checking and serialization (by FastAPI) inside of the schemas.py file.

## Testing

We tested our code by writing tests using the initial testing architecture. Some of the tests we added checked the following:

1. if a key correctly migrates to a new shard after a view change.
2. if IP addresses of the nodes in a shard can be updated with a view change.
3. the system's ability to maintain multiple randomized keys across multiple shards under a view change.
4. the system's ability to maintain 1000 randomized keys across multiple shards under view changes
5. if a shard can remain consistent after the primary node is dropped.

## Group Members

### Thai Villaluna

I worked on the consistent hashing implementation, including the circle implementation and getting GETS/PUTS to properly redirect to the correct shards. I also worked on test cases, including stress testing with lots of randomly generated keys and view changes, and fixing edge cases of view changes.

### Joshua Sojan

I worked on the virtual node/hash collision handling implementations, improving the view function to handle a vast set of test cases, creating randomized key test cases, and implementing proper parallel_view_broadcast test cases.

### Adam Martinez

I worked on logic for view changes, particularly around the balancing of keys, replication of storage, and consistency. I also helped with test cases related to balancing and consistency.

## LLMs

We did not use LLMs as part of this assignment. We relied on office hours, lectures, and notes.
