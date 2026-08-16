package clientStub

import (
	"local/clientapi/rpc/api"
	"local/lib/nodeset"
	"local/lib/rpc"
	"local/multicast/transport"
)

func Put(g *nodeset.Group, key string, value string) {
	rpc.FunctionClientStub[any](transport.ResolveNetAddr(g.Leader.Addr), api.Put, api.PutArgs{Key: key, Value: value})
}

func Get(g *nodeset.Group, key string) string {
	return rpc.FunctionClientStub[string](transport.ResolveNetAddr(g.Leader.Addr), api.Get, api.GetArgs{Key: key})
}
