# Names and IDs

| Name       | CWL ID | SID      
|------------|--------|----------
| Cooper Webb| webb47 | 64017890
| Willis Cao | wcao09 | 30939573 

# One Page Writeup

### Strengths and weakness of the `transport` protocol and `rpc` package comparison

The provided implementation for `transport` and `rpc` was much more robust than our implementation. The transport protocol allows for the retransmission of a message until an ack is received, this allows for a 'at least once' delivery guarantee. Contrasted with our implementation of 'at most once' message delivery, retransmission makes the protocol more robust. This protocol also allows for detection of duplicate calls on the Listen side, where it will send an additional ack back. The only downside of this implementation compared to ours is that excessive retransmissions might lead to increased network traffic which can result in server failures and delays in message processing. But we believe that an increase in network traffic is a worthwhile trade-off for increased robustness of message delivery. 

Apart from the retransmissions, a lot of the fundamentals of the calling and listening functions within transport were quite similar between the provided implementation and ours. Both implementations make use of go routines in the Listen function and communication between Listen and Call are handled through channels (for pending calls and awaiting acks).

The provided rpc package provided a higher level of abstraction with the generic RPC ServerStub and ClientStub methods (as demonstrated below). Our implementation contained a lot of replicated code in regards to JSON marshalling within the client and server stubs. It is quite an elegant solution to use generic type parameters (ex. R any) to allow for re-use for different struct types. 

Aside from the increased abstraction, the core logic for registering and invoking remote procedure calls appears to be quite similar between the two. Both implementations make use of globalObjectId's for proxy objects/calls.


#### Example of increased abstraction:
```go
func FunctionServerStub[A any](argData []byte, call func(args A) any) []byte {
	var args A
	json.Unmarshal(argData, &args)
	res := call(args)
	resData, err := json.Marshal(res)
	if err != nil {
		panic(err)
	}
	return resData
}
```

### Timestamps and the perspective of transparency and modularity

We added timestamps to the multicast transport protocol by wrapping traditional rpc payloads in a multicast message struct that incorporates the senders timevector (shown below). This still remains quite transparent to the client process (chat), as they simply start an rpc service, bind to the control service and register a group. All proceeding actions (ex. chat.Post(g, msg)) will have the multicast and rpc protocol obscured from the client.

Every message is now routed through the new multicast scheduled delivery function, that differentiates between multicast and standard RPC calls. It does so by inspecting the JSON message for optional fields ( GroupName, SenderIndex, and TimeVec). If these fields are present, the message is processed as a multicast call, otherwise it is immediately handed off to its handleCall method (non-multicast).

### How similar/differ are normal rpc calls from multicast calls?

When a message is processed as a multicast call, it is compared against the groups current timevector and determines if it can be delivered (causally ordered). If it can't immediately be delivered it will be held in a queue (along with its handlecall function), until the timevectors between the group and the message are in order causally. 

To conclude, the multicast calls aren't exactly similar or different from rpc calls. They add an additional layer of functionality on top of the existing rpc architecture. Allowing for nodes to send batches of rpc calls to all other nodes and holdback multicast messages until timevectors causally order each other. Upon multicast message delivery, the exact same rpc machinery is used as before.

#### Multicast struct (RPC payload wrapper)
```go
type Message struct {
	GroupName   string   `json:"group_name,omitempty"`
	SenderIndex uint32   `json:"sender_index,omitempty"`
	TimeVec     []uint32 `json:"time_vec,omitempty"`
	Payload     []byte   `json:"payload"`
}
```

### Correctness
Our implementation only enforces a strict order on messages
that are causally related. Messages that are not causally related
can appear in a different order on different nodes. To accomplish this,
we implemented the algorithm from the textbook DS 4.02 p. 270-271, whereby
we (1) increment a process' timestamp upon sending, and set it to the element-wise
maximum when a message is delivered, and (2) delay delivery of the message
until its timestamp is exactly 1 greater than the recipient's
timestamp at the sender's index, and when the message timestamp is 
less than or equal to the sender's at all other indices.

### Testing Strategy
In our implementation, we believed it was important that our tests
covered a few key scenarios. Each of these is reflected in at least
one of the `testingStrategies` in `scriptedChat.go` (set `testingStrategy` in `init()` to
control which testing strategy is used in the switch statement):

- Messages that are causally ordered should be viewed in the same order
for all nodes. `case 2` covers this in a naive way, where one node waits
for another node to send a message before sending its own. `case 3` demonstrates
how if one node sees another node's messages before sending its own, it must now
be causally ordered, and the same order must be maintained across nodes.
- Messages that are not causally ordered should not be forced to follow a total order.
`case 0` shows how the messages can be in a different order for each node when messages are sent
simultaneously.
- Our implementation supports new users, so the addition of a new user
to the group should start a new epoch, with each node's timestamp vector
size growing by 1 and resetting to 0 across the board.

To support these testing strategies, a few changes were necessary:

- The timestamp vector and either `received` or `delivered` is printed
after each event to make the distinction between a message being received
and being delivered to the application. This allows us to see when a message
is waiting, and allows us to be sure that our ordering works as expected.
- The `slowNode` functionality was expanded so that each node can
have slow transmission to any number of other nodes. `getAllSlowNodes(x, y)`
was also implemented to support test cases such as `case 3` where we can
use slow channels between *all* nodes to demonstrate how causal ordering
can be enforced or not enforced differently depending on the timing of messages.
