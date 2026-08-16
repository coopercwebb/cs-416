package main

import (
	"fmt"
	authclient "local/cmd/authd/rpc/clientStub"
	authserver "local/cmd/authd/rpc/serverStub"
	dbclient "local/cmd/dbd/rpc/clientStub"
	"local/lib/transport"
	"os"
	"time"
)

func main() {
	if len(os.Args) != 2 {
		panic(fmt.Errorf("usage: %s <serverAddr>", os.Args[0]))
	}
	dbclient.Bind(os.Args[1])
	authclient.Bind(transport.LocalAddr())
	authserver.Register()
	go transport.Listen()
	fmt.Println("authd listening on " + transport.LocalAddr())
	dbclient.AssociateService("authd", transport.LocalAddr())
	for {
		// could use sync.waitgroup instead
		time.Sleep(time.Second)
	}
}
