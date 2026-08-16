package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"local/lib/transport"
	"local/lib/transport/types"
	"local/multicast"
	MCTypes "local/multicast/types"
	"sync"
)

func Multicast(payload *bytes.Buffer, g *multicast.Group) (result *bytes.Buffer) {
	var wg sync.WaitGroup
	var mx sync.Mutex
	// increment clock on send
	g.Mtx.Lock()
	g.Clock++
	for _, node := range g.Nodeset.Nodeset() {
		wg.Add(1)
		go func() {
			msg := MCTypes.MCMessage{GroupName: g.Nodeset.Name, NodeID: g.Nodeset.NodeId(), Priority: MCTypes.CreatePriority(g.Clock, g.Nodeset.NodeId()), Payload: payload.Bytes()}
			jsonData, _ := json.Marshal(msg)
			r, e := transport.Call(bytes.NewBuffer(jsonData), ResolveNetAddr(node.Addr))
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
	g.Mtx.Unlock()
	return
}

func Call(payload *bytes.Buffer, to types.NetAddr) (result *bytes.Buffer, err error) {
	// marshalling into Message is still required as all calls go through ScheduleDelivery
	msg := MCTypes.MCMessage{Payload: payload.Bytes()}
	jsonData, _ := json.Marshal(msg)
	result, err = transport.Call(bytes.NewBuffer(jsonData), to)
	return
}

func Listen(context context.Context, handleCall func(msg *bytes.Buffer, from types.NetAddr) []byte) {
	transport.Listen(context, func(msg *bytes.Buffer, from types.NetAddr) []byte {
		return multicast.ScheduleDelivery(handleCall, msg, from)
	})
}

func LocalAddr() types.NetAddr {
	return transport.LocalAddr()
}

func ResolveNetAddr(addr string) types.NetAddr {
	return transport.ResolveNetAddr(addr)
}
