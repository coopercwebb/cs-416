package types

import "bytes"

type MCMessage struct {
	GroupName string   `json:"group_name,omitempty"`
	NodeID    uint32   `json:"node_id,omitempty"`
	Priority  Priority `json:"priority,omitempty"` // <Clock> + <NodeID> allows for tie-breaking (based on higher NodeID)
	Payload   []byte   `json:"payload,omitempty"`
}

func (m MCMessage) Equals(other MCMessage) bool {
	// don't need to check nodeID
	return m.GroupName == other.GroupName &&
		m.Priority == other.Priority &&
		bytes.Equal(m.Payload, other.Payload)
}

type Priority uint64

func CreatePriority(clock uint32, nodeID uint32) Priority {
	newPriority := (uint64(clock) << 32) | uint64(nodeID)
	return Priority(newPriority)
}

func (p Priority) GetNodeID() uint32 {
	return uint32(p)
}

func (p Priority) GetClock() uint32 {
	return uint32(p >> 32)
}
