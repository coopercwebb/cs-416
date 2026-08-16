package serverStub

import (
	"encoding/json"
	"local/lib/transport"
	"local/message/rpc/proxy"
)

func Register() {
	transport.RegisterServerStub("PushMessage", PushMessage)
}

func PushMessage(argData []byte) []byte {
	var proxyParams proxy.ProxyParams
	err := json.Unmarshal(argData, &proxyParams)
	if err != nil {
		panic(err)
	}
	r := proxy.GlobalObjectIdToLocalObject(proxyParams.Gid)
	r.MessageReceived(proxyParams.Msg)
	return nil // TODO: is this a correct return
}
