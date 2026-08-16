package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	listenerserver "local/cmd/chat/listener/rpc/serverStub"
	"os"
	"strings"

	authTypes "local/auth/types"
	authclient "local/cmd/authd/rpc/clientStub"
	"local/cmd/chat/listener"
	dbclient "local/cmd/dbd/rpc/clientStub"
	messageclient "local/cmd/messaged/rpc/clientStub"
	"local/lib/finalizer"
	"local/lib/transport"
	"local/message/types"
)

func main() {
	if len(os.Args) != 5 {
		fmt.Println("usage: db_socket s|l user password")
		return
	}
	dbclient.Bind(os.Args[1])
	listenerserver.Register()
	go transport.Listen()
	authclient.Bind(dbclient.ResolveName("authd"))
	messageclient.Bind(dbclient.ResolveName("messaged"))
	fmt.Println("listening on " + transport.LocalAddr())

	signupOrLogin := os.Args[2]
	userId := os.Args[3]
	password := os.Args[4]

	var cap authTypes.UserCap

	// Setup a finalizer context to avoid "memory leak" of receiver ref on exit
	ctx, cancel := finalizer.WithCancel(context.Background())
	defer func() { cancel(); <-ctx.Done() }()
	finalizer.AfterFunc(ctx, func() {
		if cap != 0 {
			messageclient.SetReceiver(cap, listener.MessageListener(cap), false)
		}
	})

	if signupOrLogin == "s" {
		if !authclient.Signup(userId, password) {
			fmt.Println("signup failure")
			return
		}
	}
	cap = authclient.Login(userId, password)
	if cap == 0 {
		fmt.Println("login failure")
		return
	}

	reader := bufio.NewReader(os.Stdin)

	for {
		select {
		case <-ctx.Done():
			return
		default:
			fmt.Print("> ")
			cmd, err := reader.ReadString('\n')
			select {
			case <-ctx.Done():
				return
			default:
				if err == io.EOF {
					return
				}
				if err != nil {
					panic(err)
				}
				toks := strings.Fields(string(cmd))
				if len(toks) == 0 {
					fmt.Println(usage)
					continue
				}
				switch toks[0] {
				case "allow":
					messageclient.SetSendingAllowed(cap, toks[1], true)
					fmt.Printf("User %s allowed to send messages\n", toks[1])
				case "block":
					messageclient.SetSendingAllowed(cap, toks[1], false)
					fmt.Printf("User %s blocked from sending messages\n", toks[1])
				case "s":
					sent := messageclient.Send(cap, toks[1], strings.Join(toks[2:], " "))
					if !sent {
						fmt.Println("Invalid receiver")
					}
				case "read":
					readAll(cap)
				case "push":
					fmt.Println("New messages will be pushed automatically")
					messageclient.SetReceiver(cap, listener.MessageListener(cap), true)
					readAll(cap)
				case "pull":
					messageclient.SetReceiver(cap, listener.MessageListener(cap), false)
					fmt.Println("You must use 'read' to check for new messages")
				default:
					fmt.Println(usage)
				}
			}
		}
	}
}

func readAll(cap authTypes.UserCap) {
	for {
		msg := messageclient.Receive(cap)
		if msg == nil {
			break
		}
		printMsg(msg)
	}
}

var usage = "usage: s <user> <message> | read | push | pull | allow <user> | block <user>"

func printMsg(msg *types.Message) {
	fmt.Printf("%s: %s\n", msg.From, msg.Text)
}
