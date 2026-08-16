package proxy

import (
	"encoding/json"
	"local/lib/transport"
	"local/message/types"
	"math/rand/v2"
)

type ReceiverProxy RemoteObjectId

func (r ReceiverProxy) MessageReceived(msg types.Message) {
	buf, err := json.Marshal(ProxyParams{Gid: r.Gid, Msg: msg})
	if err != nil {
		panic(err)
	}
	transport.Call(r.Host, "PushMessage", buf)
	// TODO: return required?
}

func LocalObjectToRemoteReference(r types.Receiver) *RemoteObjectId {
	// check if rid has already been generated for this object
	if rid, exists := receiverToRID[r]; exists {
		return rid
	}
	rid := &RemoteObjectId{
		Host: transport.LocalAddr(),
		Gid:  GlobalObjectId(rand.Uint64()),
	}
	globalObjectIdToLocalObjectMap[rid.Gid] = r
	receiverToRID[r] = rid
	return rid
}

func RemoteObjectIdToProxy(rid RemoteObjectId) *ReceiverProxy {
	if p, exists := ridToProxy[rid]; exists {
		return p
	}
	p := &ReceiverProxy{
		Host: rid.Host,
		Gid:  rid.Gid,
	}
	ridToProxy[rid] = p
	return p
}

func GlobalObjectIdToLocalObject(gid GlobalObjectId) types.Receiver {
	return globalObjectIdToLocalObjectMap[gid]
}

type RemoteObjectId struct {
	Host string
	Gid  GlobalObjectId
}

type ProxyParams struct {
	Gid GlobalObjectId
	Msg types.Message
}

type GlobalObjectId uint64

var globalObjectIdToLocalObjectMap = make(map[GlobalObjectId]types.Receiver)
var receiverToRID = make(map[types.Receiver]*RemoteObjectId)
var ridToProxy = make(map[RemoteObjectId]*ReceiverProxy)
