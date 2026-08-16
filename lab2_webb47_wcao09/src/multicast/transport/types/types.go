package types

type Message struct {
	GroupName   string   `json:"group_name,omitempty"`
	SenderIndex uint32   `json:"sender_index,omitempty"`
	TimeVec     []uint32 `json:"time_vec,omitempty"`
	Payload     []byte   `json:"payload"`
}
