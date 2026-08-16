package main

import (
	"fmt"
	authclient "local/cmd/authd/rpc/clientStub"
	dbclient "local/cmd/dbd/rpc/clientStub"
	messageclient "local/cmd/messaged/rpc/clientStub"
	messageserver "local/cmd/messaged/rpc/serverStub"
	"local/lib/transport"
	"os"
	"time"
)

func main() {
	if len(os.Args) != 2 {
		panic(fmt.Errorf("usage: %s <serverAddr>", os.Args[0]))
	}
	dbclient.Bind(os.Args[1])
	messageclient.Bind(transport.LocalAddr())
	messageserver.Register()
	go transport.Listen()
	fmt.Println("messaged listening on " + transport.LocalAddr())
	dbclient.AssociateService("messaged", transport.LocalAddr())
	authclient.Bind(dbclient.ResolveName("authd"))
	for {
		// could use sync.waitgroup instead
		time.Sleep(time.Second)
	}
}
