package main

import (
	"fmt"
	"local/cmd/dbd/rpc/serverStub"
	"local/lib/transport"
)

func main() {
	serverStub.Register()
	fmt.Println("listening on " + transport.LocalAddr())
	transport.Listen()
}
