package serverStub

import (
	"encoding/json"
	"fmt"
	"local/cmd/dbd/rpc/api"
	"local/db"
	"local/lib/transport"
)

func Register() {
	transport.RegisterServerStub("AssociateService", AssociateService)
	transport.RegisterServerStub("ResolveName", ResolveName)
}

func AssociateService(argData []byte) []byte {
	var service api.Service
	err := json.Unmarshal(argData, &service)
	if err != nil {
		panic(err)
	}
	db.Put(service.Name, service.Address)
	serviceAddress := db.Get(service.Name)
	fmt.Println("KEY: " + service.Name + ", VALUE: " + serviceAddress + " successfully added to db.")
	buf, err := json.Marshal(serviceAddress)
	if err != nil {
		panic(err)
	}
	return buf
}

func ResolveName(argData []byte) []byte {
	var service string
	err := json.Unmarshal(argData, &service)
	if err != nil {
		panic(err)
	}
	socket := db.Get(service)
	fmt.Println("NAME: " + service + ", SOCKET: " + socket)
	buf, err := json.Marshal(socket)
	if err != nil {
		panic(err)
	}
	return buf
}
