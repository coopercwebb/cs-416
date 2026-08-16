package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"local/lib/transport"
	"local/lib/transport/types"
	"local/multicast"
	MCTypes "local/multicast/transport/types"
	"math/rand/v2"
	"time"
)

func Multicast(payload *bytes.Buffer, g *multicast.Group) *bytes.Buffer {
	// increment self_index in timevector on send
	g.Mtx.Lock()
	g.TimeVec[g.Nodeset.NodeId()]++
	g.Mtx.Unlock()
	for _, node := range g.Nodeset.Nodeset() {
		msg := MCTypes.Message{GroupName: g.Nodeset.Name, SenderIndex: g.SelfPos, TimeVec: g.TimeVec, Payload: payload.Bytes()}
		jsonData, _ := json.Marshal(msg)
		if node.Id != g.Nodeset.NodeId() {
			go func() {
				if contains(slowNodes, node.Addr) {
					time.Sleep(time.Duration(rand.Uint32()%15000) * time.Millisecond)
				}
				_, e := transport.Call(bytes.NewBuffer(jsonData), ResolveNetAddr(node.Addr))
				if e != nil {
					panic(e)
				}
			}()
		}
	}
	return bytes.NewBuffer(make([]byte, 0))
}

func Call(payload *bytes.Buffer, to types.NetAddr) (result *bytes.Buffer, err error) {
	// marshalling into Message is still required as all calls go through ScheduleDelivery
	// omit timevec (not a multicast)
	msg := MCTypes.Message{Payload: payload.Bytes()}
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

func contains(nodes []string, node string) bool {
	for _, n := range nodes {
		if n == node {
			return true
		}
	}
	return false
}

func AddSlowNode(node string) {
	slowNodes = append(slowNodes, node)
}

var slowNodes []string
