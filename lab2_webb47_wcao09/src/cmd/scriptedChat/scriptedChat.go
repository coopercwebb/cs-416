package main

import (
	"context"
	"fmt"
	"local/chat"
	"local/chat/rpc/serverStub"
	"local/lib/finalizer"
	"local/lib/nodeset/control"
	"local/lib/rpc"
	"local/multicast"
	"local/multicast/transport"
	"os"
)

func init() {
	// Change this variable to choose which testingStrategy to run
	testingStrategy := 3

	switch testingStrategy {
	case 0: // a>b>c, d>e>f, but either abc or def can happen first
		numNodes = 2
		ws(0, "", "a", "b", "c")
		ws(1, "", "d", "e", "f")
		slowChannels = []channel{{0, 1}}
	case 1: // a>b>c>d>e>f
		numNodes = 2
		ws(0, "", "a", "b", "c")
		ws(1, "c", "d", "e", "f")
		slowChannels = []channel{{0, 1}}
	case 2: // _1>_2>_3, b3>c1
		numNodes = 3
		ws(0, "", "a1", "a2", "a3")
		ws(1, "", "b1", "b2", "b3")
		ws(2, "b3", "c1", "c2", "c3")
		slowChannels = []channel{{0, 1}, {0, 2}}
	case 3: // _1>_2, but a-f in any order
		numNodes = 6
		ws(0, "", "a1", "a2")
		ws(1, "", "b1", "b2")
		ws(2, "", "c1", "c2")
		ws(3, "", "d1", "d2")
		ws(4, "", "e1", "e2")
		ws(5, "", "f1", "f2")
		slowChannels = getAllSlowNodes(0, 5)
		// Set all connections between nodes in the range of (0, 5) inclusive to be slow
	default:
		numNodes = 3
	}
}

func main() {
	displayCh := make(chan string, 100)
	ctx, cancel := finalizer.WithCancel(context.Background())
	defer func() { cancel(); <-ctx.Done() }()
	control.Bind(os.Args[1])
	serverStub.Register()
	rpc.Start(ctx)

	g := multicast.NewGroup(control.Add(ctx, "chat"))

	chat.SetDisplayFunc(func(msg string) {
		fmt.Println(msg)
		displayCh <- msg
	})

	control.AwaitSize(g.Nodeset, numNodes)
	for _, c := range slowChannels {
		if c.from == g.Nodeset.NodeId() {
			transport.AddSlowNode(g.Nodeset.Nodeset()[c.to].Addr)
		}
	}

	for _, s := range script[g.Nodeset.NodeId()] {
		if s.waitFor != "" {
			for {
				if <-displayCh == s.waitFor {
					break
				}
			}
		}
		for _, i := range s.issues {
			fmt.Println(i)
			chat.Post(g, i)
		}
	}
	for {
		<-displayCh
	}
}

func getAllSlowNodes(first uint32, last uint32) []channel {
	var nodes []channel
	for i := first; i <= last; i++ {
		for j := first; j <= last; j++ {
			if i != j {
				nodes = append(nodes, channel{i, j})
			}
		}
	}
	return nodes
}

type step struct {
	waitFor string
	issues  []string
}
type channel struct {
	from uint32
	to   uint32
}

var script = make(map[uint32][]step)
var slowChannels []channel
var numNodes int

func ws(nodeId uint32, waitFor string, issue ...string) {
	script[nodeId] = append(script[nodeId], step{waitFor, issue})
}
