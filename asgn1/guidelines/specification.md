# Project API

The key words "MUST", "MUST NOT", "REQUIRED", "SHALL", "SHALL NOT", "SHOULD",
"SHOULD NOT", "RECOMMENDED", "MAY", and "OPTIONAL" in this document are to be
interpreted as described in [RFC
2119](https://datatracker.ietf.org/doc/html/rfc2119).

## Causal Convergence

Your service MUST uphold "causal convergence" which is a combination of causal
consistency and eventual consistency, defined in more depth in the [assignment 2
document](./assignment2.md).

## Definitions
- **service**: the total collection of machines
- **server**: a given machine in the service
- **node**: synonym of server
- **topology**: how many servers there are and how they are connected 
- **replica**: a specific type of server which replicates data also stored on other
  servers

## Environment Variables

- **N**: some number of seconds used throughout the specification. As different
  workloads may require more or less time to synchronize, we provide it to
  the container as an environment variable. N will be no greater than 10. You
  SHOULD NOT use this variable except for configuring how often replicas
  try to sync with one another for eventual consistency. Nodes not partitioned
  from one another MUST be totally consistent after N seconds of no PUT requests
  (`/view` or `/data/{key}`).
- **NODE_IDENTIFIER**: the node id of the replica. 

## Cookies

If the server has previously set a Set-Cookie header in a response to a client
request then the client SHALL set a Cookie header with the value from the Set-Cookie
header. The service SHOULD use cookies to ensure causal convergence is upheld. 

Note the following character restrictions on a cookie value:

> A \<cookie-value\> can optionally be wrapped in double quotes and include any
 US-ASCII character excluding control characters (ASCII characters 0 up to 31
 and ASCII character 127), Whitespace, double quotes, commas, semicolons, and
 backslashes.

source:
[mdn](https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Headers/Set-Cookie),
also see [this StackOverflow answer](https://stackoverflow.com/a/1969339).

Furthermore, the total size of all cookies accepted by http clients and servers
alike is often limited to 4096 bytes. So, for the sake of this assignment, the
number of unique keys causally linked under the "happens before" relationship
will not exceed 50. In other words, there will never be values stored under 50
keys that happened before another value stored under a specific key.
Furthermore, the total string length of keys causally linked will not exceed
1000 bytes. These constraints should guarantee that the service will never need
to set a cookie greater than 4096 bytes.

## Server

All replicas MUST listen for incoming HTTP requests on port 8081.
Your replica MUST adhere to the spec even when multiple clients
send requests to your replica at once.

However it is guaranteed that a specific client SHALL NOT send multiple
concurrent requests at once and SHALL wait for a response from the service
before making another request.

## Eventual Consistency Syncing

To ensure that your service is eventually consistent in the fullness of time (up
to N seconds after the latest PUT request when no servers are partitioned)
replicas must communicate with one another to sync data. Note that replicas MUST
send only the data necessary to get the service to be eventually consistent and
thus MUST NOT resend the entire key-value store on every sync. To ensure you
adhere to this, the grading script will track how much is sent over the network
to be sure that your sync time scales with the size of the PUT requests in the
last N seconds and does not scale with the total size of all PUT requests ever
issued to the service. 

How you wish to sync is up to you and you are welcome to open additional ports
on your server in addition to 8081 if you'd like to separate out syncing from
your HTTP server. Be sure to expose any additional ports your server binds to in
your Dockerfile!

## GET `/ping`

### Request

The request SHALL have an empty body.

### Response

The service MUST return an HTTP response with a status code of 200 and an empty
body within a timely manner (at most N seconds from receiving the request).

## PUT `/view`

Gives the server a list of all known nodes and views. The term "shard" will be 
defined in a future assignment and for now all servers will always belong to the
"defaultShard".

This endpoint is useful for upholding eventual consistency because it alerts the
replicas of their neighbors so they know who to periodically sync with. It is
also useful to onboard a new node to the view and have a client wait for the new
node to be ready to receive requests.

A client SHALL broadcast any new view to all alive nodes in the network. When a
new node comes online the current view will be broadcasted to all nodes and no
additional requests will be made by any client after reanimation until all
replicas reply to a `/ping` request with a 200 status code.

If the set of node ids in a given shard is different from the prior view change
then it is guaranteed that all nodes in the shard will be alive and reachable by
all other nodes for at least N seconds after the view change.

In contrast, if only the IP addresses of the nodes changed then there are no
guarantees about the current state of the network.

### Request

The HTTP request SHALL have the following HTTP headers:

- Content-Type: application/json
- Content-Length: <length>

The body of the request SHALL be JSON in the following format:

```json 
{ 
  "defaultShard": [
    {"address": "196.168.0.1:8081", "id": 0},
    {"address": "196.168.0.2:8081", "id": 1},
    {"address": "196.168.0.3:8081", "id": 2}
  ] 
} 
```

This is just an example, the "defaultShard" MAY contain any number of nodes.

The "id" field is a nonnegative integer, not a string.

### Response

The service MUST return an HTTP response with a status code of 200 and an empty
body within a timely manner (at most N seconds from receiving the request).

## PUT `/data/{key}`

A request for the service to store the body content as the value under the
specified `key`.

The {key} placeholder above in the path has a maximum length of 128 characters
and can consist of the alphanumeric characters along with the dash (-). The body
content SHALL be ASCII text. 

### Parameters


- key: guaranteed to match the following regex: `[0-9a-zA-Z-]{0,128}`.
- body: guaranteed to be ASCII text

The HTTP Request MAY also have the Cookie header set if the client making the
request previously received a Response from any replica in the service with a
Set-Cookie header.

### Response

The response MUST only be sent once the body content has been stored under the
specified `key` so that future GET requests will return the value. The response
status code MUST be a 200 and the service MUST reply within a timely manner (at
most N seconds from receiving the request). Once the response to a PUT
request has been sent it is considered acknowledged.

The response MAY include a Set-Cookie header that the client SHALL attach
to their subsequent requests to the service.

## GET `/data/{key}`

The {key} placeholder above in the path has a maximum length of 128 characters
and can consist of the alphanumeric characters along with the dash (-). The HTTP
request SHALL have the following HTTP headers:

### Parameters
- key: guaranteed to match the following regex: `[0-9a-zA-Z-]{0,128}`.
- body: guaranteed to be empty

The HTTP Request MAY also have the Cookie header set if the client making the
request previously received a Response from any replica in the service with a
Set-Cookie header.

### Response

If replying with the value in the store would result in a violation of causal
convergence then the service MUST instead reply with a 503 status code.

If returning a value does not violate causal convergence then the server
MUST behave as follows:

If this server has no knowledge of any write under the specified `key` yet, the
status code MUST be 404 and the body MUST be empty. Otherwise, the server MUST
reply with a status code of 200 and the latest stored value, in terms of the
total order specified for causal convergence in the [Assignment 2
document](./assignment2.md).

The response MAY include a Set-Cookie header that the client SHALL attach
to subsequent requests to the service.

No matter the status code being returned, the server MUST reply within a timely
manner (at most N seconds from receiving the request).
