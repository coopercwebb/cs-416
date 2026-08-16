package clientStub

import (
	"encoding/json"
	authTypes "local/auth/types"
	"local/cmd/messaged/rpc/api"
	"local/lib/transport"
	"local/message/rpc/proxy"
	"local/message/types"
)

func Bind(addr string) {
	server = addr
}

func Send(user authTypes.UserCap, to string, text string) bool {
	buf, err := json.Marshal(api.SendParams{User: user, To: to, Text: text})
	if err != nil {
		panic(err)
	}
	rBuf := transport.Call(server, "Send", buf)
	var result bool
	err = json.Unmarshal(rBuf, &result)
	if err != nil {
		panic(err)
	}
	return result
}

func Receive(user authTypes.UserCap) *types.Message {
	buf, err := json.Marshal(user)
	if err != nil {
		panic(err)
	}
	rBuf := transport.Call(server, "Receive", buf)
	var result *types.Message
	err = json.Unmarshal(rBuf, &result)
	if err != nil {
		panic(err)
	}
	return result
}

func SetReceiver(user authTypes.UserCap, receiver types.Receiver, receive bool) {
	rid := proxy.LocalObjectToRemoteReference(receiver)
	buf, err := json.Marshal(api.SetReceiverParams{User: user, Rid: rid, Receive: receive})
	if err != nil {
		panic(err)
	}
	rBuf := transport.Call(server, "SetReceiver", buf)
	var result string
	err = json.Unmarshal(rBuf, &result)
	if err != nil {
		panic(err)
	}
	//return result
}

func SetSendingAllowed(user authTypes.UserCap, from string, allowed bool) {
	buf, err := json.Marshal(api.SetSendingAllowedParams{User: user, From: from, Allowed: allowed})
	if err != nil {
		panic(err)
	}
	rBuf := transport.Call(server, "SetSendingAllowed", buf)
	var result string
	err = json.Unmarshal(rBuf, &result)
	if err != nil {
		panic(err)
	}
	//return result
}

var server string
