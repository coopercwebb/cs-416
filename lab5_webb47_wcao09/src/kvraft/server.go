package kvraft

import (
	"fmt"
	"lab5/constants"
	"lab5/labgob"
	"lab5/labrpc"
	"lab5/logger"
	"lab5/raft"
	"sync"
	"sync/atomic"
	"time"
)

type Op struct {
	// TODO: Your definitions here.
	// Field names must start with capital letters,
	// otherwise RPC will break.
	CP    ClientParams
	Key   string
	Value string
	Op    string // "Put" or "Append"
}

type KVServer struct {
	mu      sync.Mutex
	me      int
	rf      *raft.Raft
	applyCh chan raft.ApplyMsg
	dead    int32 // set by Kill()

	logger *logger.Logger
	// TODO: Your definitions here.
	keyValStore       map[string]string
	clientResultChans map[ClientParams]chan ApplyInfo
	cachedResults     map[ClientParams]string
	maxraftstate      int
}

func (kv *KVServer) Get(args *GetArgs, reply *GetReply) {
	// TODO: Your code here.
	// Task 1, Hint 3: A kvserver should not complete a Get() RPC if it is not part of a majority (so that it does not serve stale data).
	// A simple solution is to enter every Get() in the Raft log.
	// You don't have to implement the optimization for read-only operations that is described in Section 8.

	// An RPC handler should notice when Raft commits its Op, and then reply to the RPC.

	// kv.logger.Log(1, "Client has called Get")
	reply.Success = false

	getOp := Op{args.CP, args.Key, "", "Get"}
	kv.logger.Log(1, "Received  Op: %s, Key: %s", getOp.Op, getOp.Key)

	_, term, isLeader := kv.rf.Start(getOp)
	if !isLeader {
		return
	}

	ch := make(chan ApplyInfo, 1)

	kv.mu.Lock()
	kv.clientResultChans[getOp.CP] = ch
	kv.mu.Unlock()

	select {
	case result := <-ch:
		if result.Term != term || result.Op != getOp {
			// Someone else’s op was committed at that index
			return
		}
		reply.Success = true
		reply.Value = result.Val

	case <-time.After(500 * time.Millisecond):
		kv.logger.Log(1, "Get operation timed out")
		return
	}
}

func (kv *KVServer) PutAppend(args *PutAppendArgs, reply *PutAppendReply) {
	// TODO: Your code here.
	// An RPC handler should notice when Raft commits its Op, and then reply to the RPC.
	reply.Success = false

	putAppendOp := Op{args.CP, args.Key, args.Value, args.Op}
	kv.logger.Log(1, "Received Op: %s, Key: %s, Val: %s", putAppendOp.Op, putAppendOp.Key, putAppendOp.Value)

	_, term, isLeader := kv.rf.Start(putAppendOp)
	if !isLeader {
		return
	}

	ch := make(chan ApplyInfo, 1)

	kv.mu.Lock()
	kv.clientResultChans[putAppendOp.CP] = ch
	kv.mu.Unlock()

	select {
	case result := <-ch:
		if result.Term != term || result.Op != putAppendOp {
			return
		}
		reply.Success = true

	case <-time.After(500 * time.Millisecond):
		kv.logger.Log(1, "PutAppend operation timed out")
	}
}

// the tester calls Kill() when a KVServer instance won't
// be needed again. for your convenience, we supply
// code to set rf.dead (without needing a lock),
// and a killed() method to test rf.dead in
// long-running loops. you can also add your own
// code to Kill(). you're not required to do anything
// about this, but it may be convenient (for example)
// to suppress debug output from a Kill()ed instance.
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.rf.Kill()
	// TODO: Your code here, if desired.
}

func (kv *KVServer) killed() bool {
	z := atomic.LoadInt32(&kv.dead)
	return z == 1
}

func (kv *KVServer) channelMonitor() {
	for !kv.killed() {
		res := <-kv.applyCh

		if !res.CommandValid {
			continue
		}

		cmd, ok := res.Command.(Op)
		if !ok {
			continue
		}

		kv.mu.Lock()
		_, alreadyApplied := kv.cachedResults[cmd.CP]

		var val string
		switch cmd.Op {
		case "Put":
			if !alreadyApplied {
				kv.keyValStore[cmd.Key] = cmd.Value
				kv.cachedResults[cmd.CP] = ""
			}
			val = ""
		case "Append":
			if !alreadyApplied {
				kv.keyValStore[cmd.Key] += cmd.Value
				kv.cachedResults[cmd.CP] = ""
			}
			val = ""
		case "Get":
			val = kv.keyValStore[cmd.Key]
			kv.cachedResults[cmd.CP] = val
		}

		if ch, ok := kv.clientResultChans[cmd.CP]; ok {
			ch <- ApplyInfo{Op: cmd, Term: res.CommandTerm, Val: val}
			delete(kv.clientResultChans, cmd.CP)
		}
		kv.mu.Unlock()
	}
}

// servers[] contains the ports of the set of
// servers that will cooperate via Raft to
// form the fault-tolerant key/value service.
// me is the index of the current server in servers[].
// the k/v server should store snapshots through the underlying Raft
// implementation, which should call persister.SaveStateAndSnapshot() to
// atomically save the Raft state along with the snapshot.
// the k/v server should snapshot when Raft's saved state exceeds maxraftstate bytes,
// in order to allow Raft to garbage-collect its log. if maxraftstate is -1,
// you don't need to snapshot.
// StartKVServer() must return quickly, so it should start goroutines
// for any long-running work.
func StartKVServer(servers []*labrpc.ClientEnd, me int, persister *raft.Persister, maxraftstate int) *KVServer {
	// call labgob.Register on structures you want
	// Go's RPC library to marshall/unmarshall.
	labgob.Register(Op{})

	kv := new(KVServer)

	kv.logger = logger.NewLogger(me+1, true, fmt.Sprintf("kv-%d", me), constants.ClerkLoggingMap)

	kv.me = me
	kv.maxraftstate = maxraftstate // TODO: what is this

	// TODO: You may need initialization code here.

	kv.applyCh = make(chan raft.ApplyMsg, 50)
	kv.rf = raft.Make(servers, me, persister, kv.applyCh)

	kv.clientResultChans = make(map[ClientParams]chan ApplyInfo)

	// TODO: You may need initialization code here.
	// goroutines to monitor applych

	kv.keyValStore = make(map[string]string)
	kv.cachedResults = make(map[ClientParams]string)

	go kv.channelMonitor()

	return kv
}
