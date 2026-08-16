package serverStub

import (
	"encoding/json"
	authTypes "local/auth/types"
	"local/cmd/messaged/rpc/api"
	"local/lib/transport"
	"local/message"
	"local/message/rpc/proxy"
)

func Register() {
	transport.RegisterServerStub("Send", Send)
	transport.RegisterServerStub("Receive", Receive)
	transport.RegisterServerStub("SetReceiver", SetReceiver)
	transport.RegisterServerStub("SetSendingAllowed", SetSendingAllowed)
}

// Message Stubs
func Send(argData []byte) []byte {
	var sendParams api.SendParams
	err := json.Unmarshal(argData, &sendParams)
	if err != nil {
		panic(err)
	}
	res := message.Send(sendParams.User, sendParams.To, sendParams.Text)
	buf, err := json.Marshal(res)
	if err != nil {
		panic(err)
	}
	return buf
}

func Receive(argData []byte) []byte {
	var user authTypes.UserCap
	err := json.Unmarshal(argData, &user)
	if err != nil {
		panic(err)
	}
	// i believe, the proxy object is referenced here
	res := message.Receive(user)
	buf, err := json.Marshal(res)
	if err != nil {
		panic(err)
	}
	return buf
}

func SetReceiver(argData []byte) []byte {
	var setReceiverParams api.SetReceiverParams
	err := json.Unmarshal(argData, &setReceiverParams)
	if err != nil {
		panic(err)
	}
	p := proxy.RemoteObjectIdToProxy(*setReceiverParams.Rid)
	message.SetReceiver(setReceiverParams.User, p, setReceiverParams.Receive)
	buf, err := json.Marshal("SetReceiver called successfully") // Not sure what message to send back here
	if err != nil {
		panic(err)
	}
	return buf
}

func SetSendingAllowed(argData []byte) []byte {
	var setSendingAllowedParams api.SetSendingAllowedParams
	err := json.Unmarshal(argData, &setSendingAllowedParams)
	if err != nil {
		panic(err)
	}
	message.SetSendingAllowed(setSendingAllowedParams.User, setSendingAllowedParams.From, setSendingAllowedParams.Allowed)
	buf, err := json.Marshal("SetSendingAllowed called successfully") // Not sure what message to send back here
	if err != nil {
		panic(err)
	}
	return buf
}
