package multicast

import (
	"bytes"
	"encoding/json"
	"fmt"
	"local/lib/nodeset"
	"local/lib/transport/types"
	MCTypes "local/multicast/transport/types"
	"sync"
)

func NewGroup(nodeset *nodeset.Group) *Group {
	g := &Group{name: nodeset.Name, Nodeset: nodeset, SelfPos: nodeset.NodeId(), TimeVec: make([]uint32, nodeset.Size())}
	groups[nodeset.Name] = g
	g.Nodeset.AddChangeListener(func() {
		// Creating a new epoch
		g.Mtx.Lock()
		// flush pending messages, recreate timevec, reassign position
		g.PendingMessages = nil
		g.SelfPos = nodeset.NodeId()
		g.TimeVec = make([]uint32, nodeset.Size())
		g.Mtx.Unlock()
	})
	return g
}

func ScheduleDelivery(handleCall func(buf *bytes.Buffer, fromAddr types.NetAddr) []byte, buf *bytes.Buffer, fromAddr types.NetAddr) []byte {
	var msg MCTypes.Message

	json.Unmarshal(buf.Bytes(), &msg)

	if msg.TimeVec != nil {
		// msg includes a timevector (multicast call)
		fmt.Printf("msg received %v: %s\n", msg.TimeVec, string(msg.Payload))
		pndMsg := PendingMessage{msg: msg, handleCall: handleCall, fromAddr: fromAddr}
		go processMessage(pndMsg)
		return nil // display func returns nil anyway
	}

	// Otherwise process has usual (non-multicast call)
	return handleCall(bytes.NewBuffer(msg.Payload), fromAddr)
}

func processMessage(pndMsg PendingMessage) {
	// acquire group
	grp := groups[pndMsg.msg.GroupName]

	grp.Mtx.Lock()

	// drop incorrect epoch msgs
	if len(grp.TimeVec) != len(pndMsg.msg.TimeVec) {
		grp.Mtx.Unlock()
		return
	}

	var delivery = isDeliverable(pndMsg.msg.TimeVec, pndMsg.msg.SenderIndex, grp.TimeVec)
	if delivery {
		fmt.Printf("msg delivered %v: ", pndMsg.msg.TimeVec)
		pndMsg.handleCall(bytes.NewBuffer(pndMsg.msg.Payload), pndMsg.fromAddr)
		maxVector(&grp.TimeVec, pndMsg.msg.TimeVec)
	} else {
		// add new msg to the pending message slice
		grp.PendingMessages = append(grp.PendingMessages, pndMsg)
	}

	// if the message was successfully delivered, process the groups pending message slice

	// iterate through the array until no message is processed
	// alter groups time vec as necessary

	for delivery {
		delivery = false
		for i := 0; i < len(grp.PendingMessages); i++ {
			pndMsg := grp.PendingMessages[i]
			if isDeliverable(pndMsg.msg.TimeVec, pndMsg.msg.SenderIndex, grp.TimeVec) {
				fmt.Printf("msg delivered %v: ", pndMsg.msg.TimeVec)
				pndMsg.handleCall(bytes.NewBuffer(pndMsg.msg.Payload), pndMsg.fromAddr)
				removeElement(&grp.PendingMessages, i)
				maxVector(&grp.TimeVec, pndMsg.msg.TimeVec)
				delivery = true
				i--
			}
		}
	}

	grp.Mtx.Unlock()
}

// Helper functions for vector comparisons

func isDeliverable(senderTime []uint32, senderIndex uint32, receiverTime []uint32) bool {

	var i uint32
	for i = 0; i < uint32(len(receiverTime)); i++ { // A message is deliverable when:
		if i == senderIndex && senderTime[i] != receiverTime[i]+1 { // 1. senderTime[i] = receiverTime[i] + 1
			return false
		} else if i != senderIndex && senderTime[i] > receiverTime[i] { // 2 senderTime[k] <= receiverTime[k] for all k != senderIndex
			return false
		}
	}

	return true
}

func removeElement(s *[]PendingMessage, index int) {
	// Replace with last element
	(*s)[index] = (*s)[len(*s)-1]
	// Truncate slice
	(*s) = (*s)[:len(*s)-1]
}

func maxVector(hostVec *[]uint32, incomingVec []uint32) {
	for i := 0; i < len(*hostVec); i++ {
		(*hostVec)[i] = max((*hostVec)[i], incomingVec[i])
	}
}

func max(a, b uint32) uint32 {
	if a > b {
		return a
	}
	return b
}

type PendingMessage struct {
	msg        MCTypes.Message
	handleCall func(buf *bytes.Buffer, fromAddr types.NetAddr) []byte
	fromAddr   types.NetAddr
}

type Group struct {
	name            string
	Nodeset         *nodeset.Group
	Mtx             sync.Mutex
	SelfPos         uint32
	TimeVec         []uint32 // TimeVec[i] is the local logical clock for process P_i
	PendingMessages []PendingMessage
}

var groups = make(map[string]*Group)
