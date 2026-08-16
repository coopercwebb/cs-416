package clientStub

import (
	"local/lib/rpc"
	"local/lib/transport"
	"local/multicast"
	"local/store/rpc/api"
	"local/types"
)

func Put(key string, value string) {
	rpc.MulticastClientStub[any](multicast.GetGroup(types.MulticastGroupName), api.Put, api.PutArgs{Key: key, Value: value})
}

func Get(key string) string {
	return rpc.MulticastClientStub[string](multicast.GetGroup(types.MulticastGroupName), api.Get, api.GetArgs{Key: key})

}

func GetFromReplica(addr string, key string) string {
	return rpc.FunctionClientStub[string](transport.ResolveNetAddr(addr), api.Get, api.GetArgs{Key: key})
}
