package clientStub

import (
	"encoding/json"
	"local/cmd/dbd/rpc/api"
	"local/lib/transport"
)

func Bind(addr string) {
	server = addr
}

func AssociateService(name string, address string) string {
	buf, err := json.Marshal(api.Service{Name: name, Address: address})
	if err != nil {
		panic(err)
	}
	rBuf := transport.Call(server, "AssociateService", buf)
	var result string
	err = json.Unmarshal(rBuf, &result)
	if err != nil {
		panic(err)
	}
	return result
}

func ResolveName(socketName string) string {
	buf, err := json.Marshal(socketName)
	if err != nil {
		panic(err)
	}
	var socketAddress string
	rBuf := transport.Call(server, "ResolveName", buf)
	err = json.Unmarshal(rBuf, &socketAddress)
	if err != nil {
		panic(err)
	}
	return socketAddress
}

var server string
