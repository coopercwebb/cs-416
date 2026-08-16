package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	clientapi "local/clientapi/rpc/serverStub"
	"local/lib/finalizer"
	"local/lib/nodeset/control"
	"local/lib/rpc"
	"local/lib/transport"
	"local/multicast"
	MCTypes "local/multicast/types"
	store "local/store/rpc/serverStub"
	"local/types"
	"os"
	"sync"
)

func main() {
	ctx, cancel := finalizer.WithCancel(context.Background())
	defer func() { cancel(); <-ctx.Done() }()
	control.Bind(os.Args[1])
	clientapi.Register()
	store.Register()
	rpc.Start(ctx)

	multicast.RegisterAckHandler(sendAck)
	multicast.NewGroup(control.Add(ctx, types.MulticastGroupName))

	<-ctx.Done()
}

func sendAck(ackedPriority MCTypes.Priority, g *multicast.Group) (result *bytes.Buffer) {
	var wg sync.WaitGroup
	var mx sync.Mutex
	for _, node := range g.Nodeset.Nodeset() {
		wg.Add(1)
		go func() {
			// removed optional Payload, just sending GroupName and Priority
			msg := MCTypes.MCMessage{GroupName: g.Nodeset.Name, NodeID: g.Nodeset.NodeId(), Priority: ackedPriority}
			jsonData, _ := json.Marshal(msg)
			fmt.Printf("Outgoing ACK to node %v <%v, %v>\n", node.Id, ackedPriority.GetNodeID(), ackedPriority.GetClock())
			r, e := transport.Call(bytes.NewBuffer(jsonData), transport.ResolveNetAddr(node.Addr))
			if e != nil {
				panic(e)
			}
			if result == nil {
				mx.Lock()
				result = r
				mx.Unlock()
			}
			wg.Done()
		}()
	}
	wg.Wait()
	return
}
