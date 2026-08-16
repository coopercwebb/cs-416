package transport

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type Message struct {
	SequenceNum uint32
	Payload     []byte
}

type RPCParams struct {
	SequenceNum      uint32
	funcNameLen      uint32
	funcName         []byte
	ServerStubParams []byte
}

var sequenceCounter uint32

var pendingRequests = struct {
	sync.Mutex
	requests map[uint32]chan Message
}{requests: make(map[uint32]chan Message)}

func Listen() {
	for {
		data := make([]byte, 2048)
		n, from, err := conn.ReadFromUDP(data)
		if err != nil {
			panic(err)
		}

		data = data[:n]

		go handleMessage(from, data)
	}
}

// Handles incoming messages as either a RPC or a pendingRequest response
func handleMessage(from *net.UDPAddr, data []byte) {
	buf := bytes.NewBuffer(data)

	var msg Message
	binary.Read(buf, binary.NativeEndian, &msg.SequenceNum)

	pendingRequests.Lock()
	if ch, exists := pendingRequests.requests[msg.SequenceNum]; exists {
		// message is a response to a pending request
		msg.Payload = data[4:]
		ch <- msg
		delete(pendingRequests.requests, msg.SequenceNum)
		pendingRequests.Unlock()
		return
	}
	pendingRequests.Unlock()

	// message is a RPC
	var params RPCParams
	params.SequenceNum = msg.SequenceNum
	binary.Read(buf, binary.NativeEndian, &params.funcNameLen)
	params.funcName = make([]byte, params.funcNameLen)
	binary.Read(buf, binary.NativeEndian, &params.funcName)
	params.ServerStubParams = buf.Bytes()

	serverStub := dispatchRegistry[string(params.funcName)]
	if serverStub == nil {
		panic(fmt.Errorf("no server stub registered for %s", params.funcName))
	}

	// serverStub may result in a further RPC call (blocking call)
	res := serverStub(params.ServerStubParams)

	buf = bytes.NewBuffer(make([]byte, 0))
	binary.Write(buf, binary.NativeEndian, params.SequenceNum)
	binary.Write(buf, binary.NativeEndian, res)

	n, err := conn.WriteTo(buf.Bytes(), from)
	if err != nil {
		panic(err)
	}
	// size of result + size of SequenceNum
	if n != (len(res) + 4) {
		panic(fmt.Errorf("truncated send %d %d", n, len(res)))
	}
}

func Call(to string, funcName string, args []byte) []byte {
	seq := atomic.AddUint32(&sequenceCounter, 1)

	responseCh := make(chan Message)

	pendingRequests.Lock()
	pendingRequests.requests[seq] = responseCh
	pendingRequests.Unlock()

	toAddr, err := net.ResolveUDPAddr("udp", to)
	if err != nil {
		panic(err)
	}
	buf := bytes.NewBuffer(make([]byte, 0))
	binary.Write(buf, binary.NativeEndian, seq)
	binary.Write(buf, binary.NativeEndian, uint32(len(funcName)))
	binary.Write(buf, binary.NativeEndian, []byte(funcName))
	binary.Write(buf, binary.NativeEndian, args)
	n, err := conn.WriteTo(buf.Bytes(), toAddr)
	if err != nil {
		panic(err)
	}
	if n != buf.Len() {
		panic(fmt.Errorf("truncated send %d %d", n, len(args)))
	}

	// Call will now block until Listen receives a matching sequence number message
	// or it will timeout after a delay
	select {
	case resp := <-responseCh:
		return resp.Payload
	case <-time.After(5 * time.Second):
		fmt.Printf("Failed to receive response from server (Timeout)")
		return nil
	}
}

func RegisterServerStub(funcName string, serverStub func([]byte) []byte) {
	dispatchRegistry[funcName] = serverStub
}

func LocalAddr() string {
	return conn.LocalAddr().String()
}

func init() {
	addr, err := net.ResolveUDPAddr("udp", "127.0.0.1:0")
	sequenceCounter = rand.Uint32()
	if err != nil {
		panic(err)
	}
	conn, err = net.ListenUDP("udp", addr)
	if err != nil {
		panic(err)
	}
}

var conn *net.UDPConn
var dispatchRegistry = make(map[string]func([]byte) []byte)
