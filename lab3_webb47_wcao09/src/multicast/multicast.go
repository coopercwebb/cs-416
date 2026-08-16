package multicast

import (
	"bytes"
	"encoding/json"
	"fmt"
	"local/lib/nodeset"
	"local/lib/priorityQueue"
	"local/lib/transport/types"
	MCTypes "local/multicast/types"
	"strings"
	"sync"
)

type Group struct {
	name    string
	Nodeset *nodeset.Group
	pq      priorityQueue.Queue[MCTypes.Priority, QueuedMessage]
	Clock   uint32
	Mtx     sync.Mutex
}

type QueuedMessage struct {
	mcMsg        MCTypes.MCMessage
	handleCall   func(buf *bytes.Buffer, fromAddr types.NetAddr) []byte
	fromAddr     types.NetAddr
	receivedAcks map[uint32]bool
	headStatus   bool
}

func NewGroup(nodeset *nodeset.Group) *Group {
	g := &Group{name: nodeset.Name, Nodeset: nodeset, Clock: 0}
	groups[nodeset.Name] = g
	return g
}

func GetGroup(name string) *Group {
	g := groups[name]
	if g == nil {
		panic(fmt.Errorf("unknown group %s", name))
	}
	return g
}

func RegisterAckHandler(sendAck func(MCTypes.Priority, *Group) *bytes.Buffer) {
	MulticastACK = sendAck
}

func ScheduleDelivery(handleCall func(buf *bytes.Buffer, fromAddr types.NetAddr) []byte, buf *bytes.Buffer, fromAddr types.NetAddr) []byte {
	// TODO: determine when to deliver message by calling handleCall
	var mcMsg MCTypes.MCMessage

	json.Unmarshal(buf.Bytes(), &mcMsg)

	if mcMsg.GroupName != "" {
		// msg includes a group name (multicast call)
		handleMC(mcMsg, handleCall, fromAddr)
		return nil // TODO: func returns nil?
	}

	// Otherwise process as usual (non-multicast call)
	return handleCall(bytes.NewBuffer(mcMsg.Payload), fromAddr)
}

func handleMC(mcMsg MCTypes.MCMessage, handleCall func(buf *bytes.Buffer, fromAddr types.NetAddr) []byte, fromAddr types.NetAddr) {
	// acquire group
	grp := GetGroup(mcMsg.GroupName)

	grp.Mtx.Lock()
	// Determine if message or ack
	if mcMsg.Payload != nil {
		// message
		fmt.Printf("Message received from node %v <%v, %v> (node, clock): %s\n", mcMsg.NodeID, mcMsg.Priority.GetNodeID(), mcMsg.Priority.GetClock(), strings.ReplaceAll(string(mcMsg.Payload), "\n", ""))
		processMessage(grp, mcMsg.Priority,
			QueuedMessage{mcMsg: mcMsg,
				handleCall:   handleCall,
				fromAddr:     fromAddr,
				receivedAcks: make(map[uint32]bool),
				headStatus:   false})
	} else {
		// ACK
		fmt.Printf("ACK received from node %v <%v, %v> (node, clock)\n", mcMsg.NodeID, mcMsg.Priority.GetNodeID(), mcMsg.Priority.GetClock())
		processAck(grp, mcMsg.NodeID, mcMsg.Priority, handleCall, fromAddr)
	}

	grp.Mtx.Unlock()
}

func processMessage(grp *Group, p MCTypes.Priority, qMsg QueuedMessage) {
	// update Lamport clock
	grp.Clock = max(p.GetClock(), grp.Clock) + 1

	// immediately add itself to ACK table
	//qMsg.receivedAcks[grp.Nodeset.NodeId()] = true

	// enqueue
	placeholder, found := grp.pq.Find(p)
	if found { // there is already a placeholder for this message
		placeholder.mcMsg = qMsg.mcMsg // replace the payload but keep the existing receivedAcks, headStatus
		grp.pq.Replace(p, placeholder)
	} else {
		grp.pq.Enqueue(p, qMsg)
	}

	// check if qMsg is at head
	_, res := grp.pq.Head()

	if res.mcMsg.Equals(qMsg.mcMsg) {
		fmt.Println("A message arrived and was immediately placed at the head.")
		res.headStatus = true
		grp.pq.Replace(p, res)
		MulticastACK(res.mcMsg.Priority, grp)
	}
}

func processAck(grp *Group, senderID uint32, p MCTypes.Priority, handleCall func(buf *bytes.Buffer, fromAddr types.NetAddr) []byte, fromAddr types.NetAddr) {
	// update Lamport clock
	grp.Clock = max(p.GetClock(), grp.Clock) + 1

	// look for a message with priority p
	res, found := grp.pq.Find(p)
	if found { // ACK table exists in PQ, record the ACK
		res.receivedAcks[senderID] = true
		grp.pq.Replace(p, res)
	} else { // no ACK table exists in PQ, lets make one as a placeholder
		fmt.Println("We couldn't find the message for this ACK, so we'll add a placeholder into the queue...")
		// Note that this placeholder has Payload == nil
		newQMsg := QueuedMessage{mcMsg: MCTypes.MCMessage{GroupName: grp.Nodeset.Name, NodeID: p.GetNodeID(), Priority: p},
			handleCall:   handleCall,
			fromAddr:     fromAddr,
			receivedAcks: make(map[uint32]bool),
			headStatus:   false}
		// Record the ACK
		newQMsg.receivedAcks[senderID] = true
		grp.pq.Enqueue(p, newQMsg)
	}

	// iterate through the priority queue until it is empty or we encounter an undeliverable message
	for {
		if grp.pq.IsEmpty() {
			break
		}

		headP, headMsg := grp.pq.Head()

		// if this is the first time it has been headMsg, send ACK<Cj> to all nodes
		// however, if the message hasn't arrived yet (Payload == nil), we DON'T send ACKs
		if !headMsg.headStatus && headMsg.mcMsg.Payload != nil {
			headMsg.headStatus = true
			grp.pq.Replace(headP, headMsg)
			MulticastACK(headMsg.mcMsg.Priority, grp)
		}

		// if all ACKs have been accounted for, lets deliver the message
		// however, if the message hasn't arrived yet (Payload == nil), we DON'T deliver the message
		// (not that this is possible...)
		fmt.Printf("RECEIVED ACKS: %v/%v ... non-nil Payload condition: %v\n", len(headMsg.receivedAcks), grp.Nodeset.Size(), headMsg.mcMsg.Payload != nil)
		if len(headMsg.receivedAcks) == grp.Nodeset.Size() && headMsg.mcMsg.Payload != nil {
			grp.pq.Dequeue()
			fmt.Printf("Dequeued a message, %v messages remaining in the queue\n", grp.pq.Length())

			// update Lamport clock and deliver message to application layer
			grp.Clock = max(headMsg.mcMsg.Priority.GetClock(), grp.Clock) + 1
			headMsg.handleCall(bytes.NewBuffer(headMsg.mcMsg.Payload), headMsg.fromAddr)
			fmt.Printf("MESSAGE DELIVERED with timestamp <%v, %v> (nodeID, clock): %s\n", headMsg.mcMsg.Priority.GetNodeID(), headMsg.mcMsg.Priority.GetClock(), strings.ReplaceAll(string(headMsg.mcMsg.Payload), "\n", ""))
		} else {
			break
		}
	}
}

func max(a, b uint32) uint32 {
	if a > b {
		return a
	}
	return b
}

var groups = make(map[string]*Group)

var MulticastACK func(MCTypes.Priority, *Group) *bytes.Buffer
