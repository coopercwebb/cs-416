package kvraft

const (
	OK             = "OK"
	ErrNoKey       = "ErrNoKey"
	ErrWrongLeader = "ErrWrongLeader"
)

type Err string

type ClientParams struct {
	Id     int
	SeqNum int
}

// Put or Append
type PutAppendArgs struct {
	CP    ClientParams
	Key   string
	Value string
	Op    string // "Put" or "Append"
	// TODO: You'll have to add definitions here.
	// Field names must start with capital letters,
	// otherwise RPC will break.
}

type PutAppendReply struct {
	//Err         Err
	Success bool
}

type GetArgs struct {
	CP  ClientParams
	Key string
	// TODO: You'll have to add definitions here.
}

type GetReply struct {
	// Err   Err
	Success bool
	Value   string
}

type ApplyInfo struct {
	Op   Op
	Val  string
	Term int
}
