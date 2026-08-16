# Names and IDs

| Name       | CWL ID | SID      
|------------|--------|----------
| Cooper Webb| webb47 | 64017890
| Willis Cao | wcao09 | 30939573 

# One Page Writeup

Clearly and concisely addresses the following points.
1. Evaluate your *rpc* solution from the perspective of transparency.

An RPC system is transparent if it hides remote function calls and transport from the client and server. 
Our RPC implementation is transparent in the sense that the processes (`dbd`, `authd`, `messaged`, and `chat`)
only make local function calls. Remote function calls are entirely handled by the client and server stubs.
A client makes a local call to the client stub, the client stub marshals the parameters and calls the `transport`
package to pass a remote function call and its parameters to the server stub. The server stub un-marshals the parameters and
makes a local call to the named function on the server. However, our implementation is not fully transparent. A client
must be aware of the existence of the client stub in order to call it.

2. Evaluate it from the perspective of procedural modularity (e.g., how much code is duplicated in the client and server stubs)

Our RPC implementation exhibits modularity by separating RPC machinery into packages belonging to each service.
Each function call is passed from a service's client stub, through the 'transport' package `Call` function, to the
matching service's server stub. There is duplicated code for binding each service to the other services, and to
marshal the function calls through the transport layer.

3. Evaluate your `transport` package for trade-offs/limitations

Since chat.go needed to have a serverStub for remote object invocations, alterations to the provided transport package were required to allow for concurrent reading and writing through the net.UDPConn instance. In order to allow for chat.go to concurrently read UDP packets in the listen function and handle UDP writes in the call function, transport.Listen is now expected to be launched as a goroutine. The transport.Call function has been altered to block and await responses to their calls via communication through a channel from transport.Listen. In order for Listen to communicate with the proper caller through the channel, messages have been assigned incrementing sequence numbers. 

As such, a trade-off of our transport package is the added complexity of running concurrent threads for Listen and Call. Extra care must be taken to use channels and mutexes to control the transfer of messages between threads.

A limitation of our transport package is that it does not attempt to retransmit packets which did not receive a response from the server. Or if one servers our transport package is communicating with restarts (auth, db, messaged), our transport package has no ability to determine this and resolve a new socket address for the service. 