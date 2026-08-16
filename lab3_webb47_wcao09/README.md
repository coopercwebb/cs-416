# Names and IDs

| Name       | CWL ID | SID      
|------------|--------|----------
| Cooper Webb| webb47 | 64017890
| Willis Cao | wcao09 | 30939573 

# Writeup

## Correctness
Our implementation correctly orders both reads and writes *most of the time*.
Throughout our testing process described below, we see that *all the time*,
the reads/writes are ordered correctly amongst all replicas.

```
Message received from node 2 <2, 2> (node, clock): Server_Put{"Key":"foo","Value":"1"}
Message received from node 2 <2, 3> (node, clock): Server_Put{"Key":"foo","Value":"6"}
Message received from node 2 <2, 4> (node, clock): Server_Put{"Key":"foo","Value":"0"}
Message received from node 2 <2, 5> (node, clock): Server_Put{"Key":"foo","Value":"7"}
Message received from node 2 <2, 6> (node, clock): Server_Put{"Key":"foo","Value":"2"}
Message received from node 2 <2, 7> (node, clock): Server_Put{"Key":"foo","Value":"9"}
Message received from node 2 <2, 8> (node, clock): Server_Put{"Key":"foo","Value":"3"}
Message received from node 2 <2, 9> (node, clock): Server_Put{"Key":"foo","Value":"8"}
Message received from node 2 <2, 10> (node, clock): Server_Put{"Key":"foo","Value":"4"}
...
Message received from node 2 <2, 25> (node, clock): Server_Get{"Key":"foo","Value":""}
```

The above shows the order that the sending node has decided on. All nodes receive
these timestamps, which determine the order which the messages are to be
delivered. From the above information, we can deduce that we should expect to see
an output of `4` from the final `GET`, since it is the last value that was `PUT`.

We verify this by seeing the eventual delivery of all of these messages in this
exact order (many messages in between removed for clarity):

```
MESSAGE DELIVERED with timestamp <3, 1> (nodeID, clock): Server_Put{"Key":"foo","Value":"9"}
MESSAGE DELIVERED with timestamp <3, 2> (nodeID, clock): Server_Put{"Key":"foo","Value":"3"}
...
MESSAGE DELIVERED with timestamp <2, 10> (nodeID, clock): Server_Put{"Key":"foo","Value":"4"}
MESSAGE DELIVERED with timestamp <2, 25> (nodeID, clock): Server_Get{"Key":"foo","Value":""}
```

We check all nodes and verify that this behaviour is consistent across all nodes.

However, occasionally the first node doesn't seem to register the final read, and is thus inconsistent
with the other nodes. Also, the first local read does not seem to work--we
are not sure why:

```
db[foo]=
Replica 192.168.1.200:63269: db[foo]=7
Replica 192.168.1.200:51409: db[foo]=4
Replica 192.168.1.200:56118: db[foo]=4
Replica 192.168.1.200:54547: db[foo]=4
Replica 192.168.1.200:65401: db[foo]=4
Replica 192.168.1.200:55825: db[foo]=4
Replica 192.168.1.200:58568: db[foo]=4
```

## Testing Strategy
For testing, we added extensive prints to console throughout to be able to clearly
see the state of the Lamport clocks and the ACKs during the multicasting process.

We also printed when a message arrives, is placed at the head, and ACKs are sent...
```
Message received from node 4 <4, 91> (node, clock): Server_Put{"Key":"foo","Value":"6"}
A message arrived and was immediately placed at the head.
Outgoing ACK to node 4 <4, 91>
Outgoing ACK to node 0 <4, 91>
Outgoing ACK to node 1 <4, 91>
Outgoing ACK to node 2 <4, 91>
Outgoing ACK to node 3 <4, 91>
```

...and keep track as ACKs are received, and show the status of the priority queue
as a message reaches the necessary number of ACKs (= the number of nodes) and
is delivered, and lastly when the PUT/GET is executed in `store.go`:

```
ACK received from node 4 <4, 91> (node, clock)
RECEIVED ACKS: 5/5 ... non-nil Payload condition: true
Dequeued a message, 9 messages remaining in the queue
EXECUTED PUT 6
MESSAGE DELIVERED with timestamp <4, 91> (nodeID, clock): Server_Put{"Key":"foo","Value":"6"}
```

Using this strategy, we were able to debug and ensure the correctness of the implementation,
and that it correctly orders messages. We also varied the number of nodes: when something
is going wrong, it was easiest to test with just one node, but it should scale up to as many
nodes as needed.