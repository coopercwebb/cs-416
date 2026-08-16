package main

import (
	"context"
	"fmt"
	db "local/clientapi/rpc/clientStub"
	"local/lib/finalizer"
	"local/lib/nodeset"
	"local/lib/nodeset/control"
	"local/lib/rpc"
	dbNode "local/store/rpc/clientStub"
	"local/types"
	"os"
	"sync"
)

func main() {

	ctx, cancel := finalizer.WithCancel(context.Background())
	defer func() { cancel(); <-ctx.Done() }()
	control.Bind(os.Args[1])
	rpc.Start(ctx)

	g := nodeset.NewGroup(types.MulticastGroupName)
	nodeset.Update(g.Name, control.Get(g))

	var wg sync.WaitGroup
	for i := range 10 {
		wg.Add(1)
		go func() {
			db.Put(g, "foo", fmt.Sprintf("%d", i))
			wg.Done()
		}()
	}
	wg.Wait()

	fmt.Printf("db[%s]=%s\n", "foo", db.Get(g, "foo"))
	for _, k := range []string{"foo"} {
		for _, n := range g.Nodeset() {
			fmt.Printf("Replica %s: db[%s]=%s\n", n.Addr, k, dbNode.GetFromReplica(n.Addr, k))
		}
	}
}
