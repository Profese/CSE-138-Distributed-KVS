# Assignment 2:  A Causally Convergent and Eventually Consistent Key-Value Store

Due at 11:40 AM on 2026-04-28.

## Overview

The goal of this assignment is to write an HTTP server that follows the
[specification](./specification.md) that specifies a causally convergent and
eventually consistent key/value store. For this assignment several servers will
be run, servers might crash, partitions between servers might occur, and new
servers might be introduced into the service. How your service MUST handle such
interruptions *is not* specified; however, how your service MUST always behave
(even under partitions/with crashes) *is* specified. It is up to your group to
figure out how to satisfy the behavior specified even under
partitions/crashes/new servers joining.

The one nicety we guarantee is that once a server has crashed it is guaranteed
that it SHALL NOT start again. This also means it is not useful to store your
key/value pairs to disk. 

## Causal Convergence

Causal convergence (as defined [here](https://arxiv.org/pdf/1611.00580)) is a
combination of causal consistency and eventual consistency. We take their
definition and modify it to work with our key-value store. Your server MUST
uphold this document's definition of causal convergence in addition to
specifying this document's definition of eventual consistency.

Before we define causal convergence, we must define causal consistency, and
specifically the "happens before" relation. Additionally we must define eventual
consistency. The intuition built up in lecture should match these more formal 
definitions, but the additional precision of formality should help clarify the
precise requirements of the assignment.

### Happens Before

Happens before ($\rightarrow$) is defined over events. In the case of the key
value store, we find it useful to define it over the versions of values
associated with keys. For example, $a \rightarrow b$ is shorthand for
$\text{put(x, a)} \rightarrow \text{put(y, b)}$.

Notably the actual textual data being stored in the key-value store is not
necessarily the string "a" or the string "b" but rather these variables simply
refer to the put event itself in a shorthand manner. This is mainly to allow
for the syntax `get(x) => a` which indicates that the specific value stored 
under x being returned was the one created with the `put(x, a)` request.

Here are the rules which form the definition of "happens before" for the
key-value store:

- $a \rightarrow b$ if a client performs `put(x, a)` before `put(y, b)`. (write
  before write).
- $a \rightarrow b$ if a client performs `get(x) => a` (where => means
  "returns") before `put(y, b)` (read before write).
- $a \rightarrow b$ if $\exists t : a \rightarrow t \rightarrow b$
  (transitivity).

### Causal Consistency

Causal consistency stipulates that if $\mathbb{K}$ is the set of keys,
$\mathbb{V}$ is the set of values, and $\mathbb{C}$ is the set of clients, that
$\forall x,y \in \mathbb{K}, \forall a,b,d,o \in \mathbb{V}, \forall c \in
\mathbb{C}:$ 

If put(x, a) $\rightarrow$ put(y, b) and c has performed `c.get(y) => b` and
then performs `c.get(x)`, a replica MUST return "a", a value concurrent with
"a", or a value d where "a" $\rightarrow$ "d". If the replica's current stored
value does not meet this restriction then the server MUST reply with a 503
error.

In other words, if `put(x,o)` $\rightarrow$ `put(x, a)` $\rightarrow$ `put(y,
b)` and c has performed `c.get(y) => b` in the past then the service MUST NOT
reply to `c.get(x)` with o. If the service's current stored value is any value,
o, that happened before "a", then the service MUST reply with a 503 error.

To better illustrate how causal consistency works in practice, let's go over the
"Bob Smells" example from lecture. To do so, we need three clients, Alice, Bob,
and Carol, who interface with two replicas, server1 and server2. For the sake of
this example, suppose server1 cannot communicate with server2 and vice versa.
Additionally we say that the initial null value the server has by default for a
key, k, "happens before" all other values written to k. Here is the pseudocode
for "Bob Smells":

```python
server1, server2 = new Server(), new Server()
alice, bob, carol = new Client(), new Client(), new Client()

alice.put(server1, "alice", "bob smells") # Response(200)

bob.get(server1, "alice") # Response(200, "bob smells")
bob.put(server2, "bob", "f u alice") # Response(200)

carol.get(server2, "bob") # Response(200, "f u alice")
carol.get(server2, "alice") # Response(503)
```

In this case, a is "bob smells", b is "f u alice", and o is the null value
stored under "alice". $a \rightarrow b$ because of read before write
(`bob.get(server1, "alice")` followed by `bob.put(server2, "bob", "f u
alice")`). Thus, $o \rightarrow a \rightarrow b$, and so the service MUST reply
with a 503 (rather than a 404) in response to `carol.get(server2, "alice")`.


Notably if instead $o \not \rightarrow a \wedge a \not \rightarrow o$ (if this
is the case we say that o is concurrent with a, or o||a) then it would not
violate causal consistency to have the service flip-flop between returning $a$
and $o$ even to a client issuing multiple `get(x)` requests in a row. Thus it is
necessary to expand causal consistency tot causal convergence by employing
eventual consistency in order to prevent the service from flip-flopping between
two concurrent values.

### Eventual Consistency

In theory it is impossible for any test to ensure that any asynchronous
distributed service is eventually consistent. So, to be able to test whether you
implemented cross-replica synchronization, we force your service to be totally
consistent after N seconds with no PUT requests, where all servers are alive,
and when there are no partitions. In other words, after N seconds of ability to
message synchronously between all servers with no additional data entering the
system, your service MUST be totally consistent across all replicas.

To be more formal, eventual consistency, in the case of the key value store,
stipulates that there exists a total order across all values stored to a given
key and that, in the fullness of time, the latest in the total order MUST be the
one stored across all replicas for that given key.

The "fullness of time" is defined in the specification as the convergence time
of the service. The maximum convergence time allowed by our test suite (under the conditions) will vary
between tests (specified by the environment variable N) since some tests will
have to sync variable amounts of data in between the servers to bring servers up
to speed.

### Causal Convergence

Under causal convergence, we define a total order as a superset of the partial
order defined by "happens before". This means that if a -> b then b will be
later than a in our total order. However, when two values are written
concurrently, it is up to the service to determine which of two concurrent
values is later.

Whichever way you tiebreak two values PUT to the same key on different replicas,
a specific replica MUST order concurrent requests based on the order it
processed them. So, in a system with only one replica, that replica MUST
always tiebreak PUT requests from concurrent clients to whichever request most
recently was acknowledged by the replica.

One possibility for tiebreaking between multiple servers is to use your server's
system time to tiebreak, however doing so is risky because the service MUST
first obey causal order over any tiebreaking mechanism and it's easy to
accidentally over-rely on system time when testing whether your system is
causally consistent. In order to ensure groups don't over-rely on system time
the test suite will sometimes distort the system time such that the clocks on
different servers will be out of sync and further that the time on any server is
NOT guaranteed to be monotonic. In other words, the time on a specific server
might jump backwards in time.

Another possibility is to use the node identifier, provided to your container in
the NODE_IDENTIFIER environment variable, which is the approach we recommend.
For instance, two concurrent writes, w1 and w2, where w1 is written to the
server with a node identifier of 1 and w2 is written to the server with a node
identifier of 2 will have w2 be ordered after w1.

Causal convergence then uses the total order over all events for the following
rule that $\forall k \in \mathbb{K}, \forall a,b \in \mathbb{V}, \forall c
\in \mathbb{C}:$ 

If b is later than a in the total order, both a and b are stored under the same
key, k, and c already performed `c.get(k) => b` then the service MUST NOT reply
to `c.get(k)` with `a` and MAY instead reply with either `b`, a value ordered
after `b`, or a 503 status code.

Furthermore, causal convergence MUST also uphold causal consistency and this is
intuitive when considering that the total order is a superset of the causal
partial order of events.

Notably, your server MUST be both causally convergent *and* eventually
consistent.


## Setup

Have one group member navigate to their assignment 1 repository directory on
their machine. Be sure that the repository is a) shared with zejones and b) **is
NOT in the cse-138 Student Work group.**

Then run the following:

```sh
# freeze the current commit corresponding to assignment 1 to its own branch
git branch asgn1
# rename asgn1 upstream to be called upstream-asgn1
git remote rename upstream upstream-asgn1
# set the upstream to be the assignment-2 spec
git remote add upstream git@git.ucsc.edu:cse138/w26-assignment-2.git
# pull in the assignment 2 spec into the main branch
git fetch upstream main
git rebase upstream/main
git push --all
```

If you follow the above setup then you'll be able to easily fetch future updates
to this repository by running:

```sh 
git fetch upstream main
git rebase upstream/main 
```

To ensure rebases go smoothly, we strongly recommend against editing anything in
the `guidelines` or `provided_tests` directories. You of course are more than
welcome to copy anything from `provided_tests` into another directory such as
`tests` if you'd like to add onto the `provided_tests`. Since `provided_tests`
is a python module, you are also welcome to just copy `__main__.py` out of
`provided_tests` and then change the imports at the top of the file like so:

```diff
-from .tests.hello import hello_cluster
-from .tests.put_and_get import put_and_get
-from .tests.update import update
-from .utils.containers import ClusterConductor, ContainerBuilder
-from .utils.test_case import TestCase
-from .utils.util import Logger, global_logger, log
+from provided_tests.tests.hello import hello_cluster
+from provided_tests.tests.put_and_get import put_and_get
+from provided_tests.tests.update import update
+from provided_tests.utils.containers import ClusterConductor, ContainerBuilder
+from provided_tests.utils.test_case import TestCase
+from provided_tests.utils.util import Logger, global_logger, log
```

You'll also be able to import from provided_tests in your `tests` directory.


## Dependencies

You are allowed to use dependencies which do not help with the primary point
of the assignment. As a general rule, if your library is distributed systems
specific then you probably shouldn't be using it for your server (you are
welcome to use distributed system libraries ONLY for testing however). For
instance, you are allowed to use:

- your language's standard library
- an HTTP library
- a logging library
- a serialization/deserialization library (such as for json)
- a distributed system testing library (such as turmoil)
- a rpc library such as gRPC/Protobuf

If you have a library that you want to use but which you feel might be
borderline, please ask the course staff!

## Provided Tests 

Within this repository exists a basic Python tester. To setup your python
environment run the following: 

```sh 
python -m venv .venv 
source .venv/bin/activate 
python -m pip install -r provided_tests/requirements.txt 
```

Note: If you're on MacOS you might need to use the `python3` command instead of
the `python` command.

To run the test do the following:

```sh 
# if this hasn't been run in the terminal session thus far 
source .venv/bin/activate 
# you can also do ENGINE=podman if, like me, you prefer using Podman over Docker
ENGINE=docker python -m provided_tests
```

The provided tests are the mostly the same as the provided tests for assignment
1, with the addition of the `bob_smells` test as an example of partitions and
the addition of a KvsMultiClient which handles cookies and allows a client to
contact multiple servers. 

#### Suggested Expansions for the Test Suite

The specification is the ultimate source of truth for how your service should
behave and the tests currently in the provided_tests barely scratch the surface
of testing conformance to the specification. That said, here are some suggested
areas of expansion/modification for the provided test suite:
- In addition to partitions, your service MUST tolerate replicas crashing and
  handle new replicas coming online via view changes. You may need to poke
  around the testing utils to figure out how to kill servers and spawn new ones.
  Remember to broadcast the view when a new server is spawned!
- The environment variable N is also not set in the test suite. If you plan to
  use it to inform how often you sync then you should probably expand the test
  suite to support N.
- If you decide to go for tiebreaking with system time (against our
  recommendation) it might be worth figuring out how to mess with the system
  time of your containers.

## Some Unsolicited Advice on Deterministic Testing

Your server should be single threaded and the specification is written such that
only syncing requires a network call. This means that you can test causal
convergence without ever using any asynchronous calls. Thus, it is trivial to
implement your protocol in a `Server` class which takes in only the environment
variables, NODE_IDENTIFIER and N. Then `Server` can be a synchronous wrapper
around your server logic which implements `view`, `get`, `put`, and `ping` all
as synchronous functions that take in the concrete parameters (the same
parameters that the spec says the client provides in their HTTP requests) and
return the status code, the Cookie, and anything else the spec says you should
return to the given request.

Then you can implement a `Client` class, only for testing, whose sole job is
storing and sending out previously received cookie responses that the client
received from its latest call to an instance of the `Server` class.

From there it should be clear how to test your deterministically test your
system using your testing framework of choice in the language you implemented
your server in. In fact, the "bob smells" example above is a perfect
example of writing a test using such a pattern.

### Brief Shout-Out to Choreographic Programming

Brief aside, if you think you might like programming distributed systems by
naming all actors in the system, choreographic programming might be of interest
to you. Lindsey Kuper, a professor at UCSC (who will be a visiting lecturer next
week), is currently facilitating a lot of research in choreographic programming.
See
[HasChor](https://scholar.google.com/citations?view_op=view_citation&hl=en&user=TNqlmxEAAAAJ&citation_for_view=TNqlmxEAAAAJ:9ZlFYXVOiuMC)
and [ChoRus](https://users.soe.ucsc.edu/~lkuper/papers/chorus-cp24.pdf) for
further reading which are both papers authored by Lindsey's graduate students.

## Required Files/Documentation

### Dockerfile
You must include a Dockerfile in the root of the repository which has the steps
to build your container. 

Your Dockerfile MUST build for both x86_64 and arm64 architectures. Most groups
did this correctly for the first assignment and the submissions that did not do this
correctly had a note left on their assignment about how to fix this. Generally
unless you have a custom target in your Dockerfile everything should "just work"
on both x86_64 and arm64.

### README.md

You must include a README.md file in the root of the repository which explains:
1. your dependencies
2. how you did eventual consistency (syncing between your servers) 
3. how you did causal convergence (which tiebreaking strategy, what you put in
   your cookie, etc)
4. Your server's architecture (what directories/files do what)
5. how you tested your code (cite your classmates here if you used their tests!)
6. which group members did what

You must also justify every decision you made when it comes to upholding causal
convergence and eventual consistency.

If you'd like you're welcome to link out of the README.md for better
organization (e.g. have each group member write what they did in a separate
markdown file) so long as your README links to those other markdown files.

Everything in your README or transitively linked from your README must be
written by a human. No LLM text allowed!

### team.json

You must also include a team.json file in the root of your repository structured
like so with all your groupmates' emails:

```json
{ "members": ["your_cruzid@ucsc.edu", "another_cruzid@ucsc.edu"] }
```

## Submissions

To submit your repository, fill out [this google
form](https://docs.google.com/forms/d/e/1FAIpQLSfIKdRBIOLiPsZrbiiCA6u2cB8_1F-TymudbAlTkK-Vuf53jg/viewform?usp=publish-editor)
with your repository URL and your commit hash. Please ensure you are signed into
Google with your UCSC email, otherwise this form will be inaccessible. You are
welcome to resubmit up until the due date. After the due date, resubmissions are
no longer accepted. First-time submissions after the due date will count against
your grace day and may be docked credit for being late (see the syllabus for the
late policy).

Grades and feedback will be provided via git pushes to your repository via the 
zejones-asgn2-feedback branch.

## AI Policy

You are welcome to use LLMs (at your own risk) to help complete the coding part
of this assignment. All non-code in your repository, including code comments and
markdown files, MUST be written by you or your group mates manually.

### Some Unsolicited Advice on LLMs

Be warned that LLMs often make subtle mistakes and such mistakes are ultimately
your group's responsibility to catch. Such subtle mistakes tend to quickly stack
on one another and will exponentially decrease your codebase's quality if you
do not catch them quickly.

I don't believe there is enough context spread across this document, the
specification, and the provided test suite for an LLM to understand how to even
properly test causal convergence, let alone write a conformant implementation.
There is a lot of subtlety in how your service MUST act and I doubt any LLM will
understand such subtleties fully just based on the documentation provided here
alone.

I think part of what makes this course compelling, especially as LLMs threaten
the software developer job market, is that reasoning about distributed systems
is a challenging and precise engineering task that is difficult for any
non-expert to do well which also makes it incredibly difficult to outsource to
an LLM. 

Furthermore, this assignment is great for learning how to reason
about distributed systems so I would be very careful about accidentally
delegating that learning process to an LLM.
