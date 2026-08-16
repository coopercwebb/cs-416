package serverStub

import (
	"local/clientapi"
	"local/clientapi/rpc/api"
	"local/lib/rpc"
)

func Register() {
	rpc.RegisterFunc(api.Put, Put)
	rpc.RegisterFunc(api.Get, Get)
}

func Put(argData []byte) []byte {
	return rpc.FunctionServerStub[api.PutArgs](argData, func(args api.PutArgs) any {
		clientapi.Put(args.Key, args.Value)
		return nil
	})
}

func Get(argData []byte) []byte {
	return rpc.FunctionServerStub[api.GetArgs](argData, func(args api.GetArgs) any {
		return clientapi.Get(args.Key)
	})
}
