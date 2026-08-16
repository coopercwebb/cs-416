package serverStub

import (
	"local/lib/rpc"
	"local/store"
	"local/store/rpc/api"
)

func Register() {
	rpc.RegisterFunc(api.Put, Put)
	rpc.RegisterFunc(api.Get, Get)
}

func Put(argData []byte) []byte {
	return rpc.FunctionServerStub[api.PutArgs](argData, func(args api.PutArgs) any {
		store.Put(args.Key, args.Value)
		return nil
	})
}

func Get(argData []byte) []byte {
	return rpc.FunctionServerStub[api.GetArgs](argData, func(args api.GetArgs) any {
		return store.Get(args.Key)
	})
}
