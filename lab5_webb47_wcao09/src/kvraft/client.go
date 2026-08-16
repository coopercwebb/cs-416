package kvraft

import (
	"crypto/rand"
	"lab5/constants"
	"lab5/labrpc"
	"lab5/logger"
	"math/big"
	"sync"
	"time"
)

type Clerk struct {
	servers []*labrpc.ClientEnd
	logger  *logger.Logger
	// TODO: You will have to modify this struct.
	mu            sync.Mutex
	indexOfLeader int // last known index of the leader, round robin cycling
	clerkId       int
	seqNum        int
}

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	x := bigx.Int64()
	return x
}

func MakeClerk(servers []*labrpc.ClientEnd) *Clerk {
	ck := new(Clerk)
	ck.servers = servers
	// TODO: You'll have to add code here.
	ck.clerkId = int(nrand())
	ck.seqNum = 0
	ck.indexOfLeader = int(nrand()) % len(servers)
	ck.logger = logger.NewLogger(int(ck.clerkId), true, "Clerk", constants.KvLoggingMap)

	return ck
}

func (ck *Clerk) getCP() ClientParams {
	return ClientParams{ck.clerkId, ck.seqNum}
}

// fetch the current value for a key.
// returns "" if the key does not exist.
// keeps trying forever in the face of all other errors.
//
// you can send an RPC with code like this:
// ok := ck.servers[i].Call("KVServer.Get", &args, &reply)
//
// the types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. and reply must be passed as a pointer.
func (ck *Clerk) Get(key string) string {
	// TODO: You will have to modify this function.
	ck.mu.Lock()
	ck.seqNum++
	rpcArgs := GetArgs{ck.getCP(), key}
	ck.mu.Unlock()

	ck.logger.Log(1, "client get, key: %s", key)
	rpcReply := GetReply{}
	for !rpcReply.Success {
		resChan := make(chan GetReply, 1)

		go func(serverIndex int, rpcArgs GetArgs) {
			var rpcReply GetReply
			_ = ck.servers[serverIndex].Call("KVServer.Get", &rpcArgs, &rpcReply)
			resChan <- rpcReply
		}(ck.indexOfLeader, rpcArgs)

		select {
		case rpcReply = <-resChan:
			if !rpcReply.Success {
				ck.indexOfLeader = (ck.indexOfLeader + 1) % len(ck.servers)
			}
		case <-time.After(1 * time.Second):
			ck.indexOfLeader = (ck.indexOfLeader + 1) % len(ck.servers)
		}
	}

	ck.logger.Log(1, "client get, value: %s", rpcReply.Value)

	return rpcReply.Value
}

// shared by Put and Append.
//
// you can send an RPC with code like this:
// ok := ck.servers[i].Call("KVServer.PutAppend", &args, &reply)
//
// the types of args and reply (including whether they are pointers)
// must match the declared types of the RPC handler function's
// arguments. and reply must be passed as a pointer.
func (ck *Clerk) PutAppend(key string, value string, op string) {
	ck.mu.Lock()
	ck.logger.Log(1, "client putAppend, key: %s, value: %s, op: %s", key, value, op)
	ck.seqNum++
	cp := ck.getCP()
	ck.mu.Unlock()

	args := PutAppendArgs{
		CP:    cp,
		Key:   key,
		Value: value,
		Op:    op,
	}

	for {
		reply := PutAppendReply{}
		ok := ck.servers[ck.indexOfLeader].Call("KVServer.PutAppend", &args, &reply)

		if ok && reply.Success {
			return
		}

		ck.indexOfLeader = (ck.indexOfLeader + 1) % len(ck.servers)
		time.Sleep(50 * time.Millisecond)
	}
}

func (ck *Clerk) Put(key string, value string) {
	ck.PutAppend(key, value, "Put")
}
func (ck *Clerk) Append(key string, value string) {
	ck.PutAppend(key, value, "Append")
}
