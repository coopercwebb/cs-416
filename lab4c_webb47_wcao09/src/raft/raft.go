package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//

import (
	"bytes"
	"lab4/labgob"

	//	"bytes"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"lab4/constants"
	"lab4/labrpc"
	"lab4/logger"
)

// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	logger *logger.Logger
	// TODO: Your data here (4A, 4B, 4C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

	// Persistent state on all servers
	currentTerm int // atomic
	votedFor    int // atomic, -1 represents no vote
	log         []LogEntry

	// Channels
	timeoutChannel chan string
	leaderChannel  chan string
	applyCh        chan ApplyMsg
	currentRole    int // atomic (follower, candidate, leader)

	// Volatile state on on all servers
	commitIndex int // index of highest log entry known to be committed (initialized to 0,increases monotonically)
	lastApplied int // index of highest log entry applied to state machine (initialized to 0, increases monotonically)

	// Volatile State on Leaders
	nextIndex  []int // for each server, index of the next logentry to send to that server (initialized to leader last logindex+1)
	matchIndex []int // for each server, index of highest logentry known to be replicated on server (initialized to 0, increases monotonically)
}

// role types
const (
	Follower int = iota
	Candidate
	Leader
)

// logentries; each entry contains command
// for state machine, and term when entry
// was received by leader (firstindex is 1)
type LogEntry struct {
	Term    int         // term when received
	Command interface{} // command the service wants to append
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	// TODO: Your code here (4A).
	rf.mu.Lock()
	currentTerm := rf.currentTerm
	isLeader := (rf.currentRole == Leader)
	rf.mu.Unlock()
	return currentTerm, isLeader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (4C).

	// prob want to persist the following
	// currentTerm int
	// votedFor    int
	// log         []LogEntry
	// currentRole    int
	// commitIndex int
	// nextIndex  []int

	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	// e.Encode(rf.currentRole)
	e.Encode(rf.commitIndex)
	e.Encode(rf.nextIndex)
	raftstate := w.Bytes()
	rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist() {
	// Your code here (4C).
	data := rf.persister.ReadRaftState()
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var log []LogEntry
	// var currentRole int
	var commitIndex int
	var nextIndex []int

	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil ||
		// d.Decode(&currentRole) != nil ||
		d.Decode(&commitIndex) != nil ||
		d.Decode(&nextIndex) != nil {
		rf.logger.Log(1, "error when decoding from persister")
		// ERROR
	} else {
		rf.currentTerm = currentTerm
		rf.votedFor = votedFor
		rf.log = log
		// rf.currentRole = currentRole
		rf.commitIndex = commitIndex
		rf.nextIndex = nextIndex
		// rf.persist()
	}
}

// field names must start with capital letters!
type RequestVoteArgs struct {
	// TODO: Your data here (4A, 4B).
	Term         int // candidate’s term
	CandidateId  int // candidate id requesting vote
	LastLogIndex int // index of candidate’s last log entry(§5.4)
	LastLogTerm  int // term of candidate’s last log entry(§5.4)
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// TODO: Your data here (4A).
	Term        int  // currentTerm,for candidate to update itself
	VoteGranted bool // true means candidate received vote
}

// Purpose: Invoked by candidates to gather votes (§5.2)
// Implementation:
// 1. Reply false if term < currentTerm (§5.1)
// 2. If voted For is null or candidateId, and candidate’s log is at
// least as up-to-date as receiver’s log, grant vote (§5.2,§5.4)
// Input: RequestVoteArgs (struct containing candidates msg),
// RequestVoteReply (struct to capture voters reply)
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// TODO: Your code here (4A, 4B).

	rf.logger.Log(1, "received vote request")

	rf.mu.Lock()

	// If RPC request or response contains termT>currentTerm:
	// set currentTerm=T, convert to follower (§5.1)
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.currentRole = Follower
		rf.votedFor = -1
		// rf.persist()
	}

	lastTerm := rf.log[len(rf.log)-1].Term

	logOk := (args.LastLogTerm > lastTerm) || (args.LastLogTerm == lastTerm && args.LastLogIndex >= len(rf.log)-1)

	reply.Term = rf.currentTerm
	if args.Term == rf.currentTerm && logOk && (rf.votedFor == -1 || rf.votedFor == args.CandidateId) {
		rf.votedFor = args.CandidateId
		// rf.persist()
		rf.timeoutChannel <- "reset"
		rf.leaderChannel <- "reset"
		reply.VoteGranted = true
	} else {
		reply.VoteGranted = false
	}

	rf.mu.Unlock()
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// field names must start with capital letters!
type AppendEntryArgs struct {
	Term         int        // leader's term
	LeaderId     int        // so followers can redirect clients
	PrevLogIndex int        // index of log entry immediately preceding new ones
	PrevLogTerm  int        // term of prevLogIndex entry
	Entries      []LogEntry // log entries to store (empty for heartbeat)
	LeaderCommit int        // leader's commit index
}

// field names must start with capital letters!
type AppendEntriesReply struct {
	Term          int  // currentTerm, for leader to update itself
	Success       bool // true if follower contained entry matching prevLogIndex and prevLogTerm
	ConflictTerm  int
	ConflictIndex int
}

// 1. Reply false if term < currentTerm (§5.1)
// 2. Reply false if log doesn’t contain an entry at prevLogIndex
// whose term matches prev LogTerm (§5.3)
// 3. If an existing entry conflicts with a new one (same index
// but different terms), delete the existing entry and all that
// follow it (§5.3)
// 4. Append any new entries not already in the log
// 5. If leaderCommit > commitIndex, setcommitIndex=
// min(leaderCommit, index of last new entry)
func (rf *Raft) AppendEntry(args *AppendEntryArgs, reply *AppendEntriesReply) {
	// TODO: log related checks
	rf.mu.Lock()
	// rf.logger.Log(1, "received append entries from leader")

	reply.Term = rf.currentTerm

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		// rf.persist()
	}

	if args.Term == rf.currentTerm {
		rf.currentRole = Follower
		rf.leaderChannel <- "reset"
		rf.timeoutChannel <- "reset"
		// TODO: current leader change?
	}

	logOk := len(rf.log) > args.PrevLogIndex && (args.PrevLogIndex == 0 || rf.log[args.PrevLogIndex].Term == args.PrevLogTerm)

	if args.Term == rf.currentTerm && logOk {
		if args.Entries != nil && len(rf.log) > args.PrevLogIndex+1 {
			for i, entry := range args.Entries {
				curIndex := args.PrevLogIndex + 1 + i

				if curIndex < len(rf.log) {
					if rf.log[curIndex].Term != entry.Term {
						// diverging logs, truncate up to this point
						rf.log = rf.log[:curIndex]
						break
					}
				} else {
					break
				}
			}
		}

		if i := len(rf.log) - args.PrevLogIndex - 1; i < len(args.Entries) {
			msg := fmt.Sprintf("Follower appending entries, args.Entries[%d:]", i)
			rf.logger.Log(1, msg)
			rf.log = append(rf.log, args.Entries[i:]...)
			rf.persist()
		}

		for i := rf.commitIndex + 1; i <= args.LeaderCommit && i < len(rf.log); i++ {
			// deliver commited logs to applcation layer
			msg := fmt.Sprintf("Follower notified of increase in commit index. Committing: (index=%d)", i)
			rf.logger.Log(1, msg)
			rf.commitIndex++
			// only save state when increasing committed index and have applied changes to state machine
			rf.persist()
			rf.applyCh <- ApplyMsg{
				true,
				rf.log[rf.commitIndex].Command,
				i,
			}

		}

		reply.Success = true
	} else {
		// conflict handling optimization
		if len(rf.log)-1 < args.PrevLogIndex {
			reply.ConflictTerm = -1
			reply.ConflictIndex = len(rf.log)
		} else {
			reply.ConflictTerm = rf.log[args.PrevLogIndex].Term
			conflictIndex := args.PrevLogIndex
			// Get index of earliest LogEntry in ConflictTerm
			for i := 0; i < args.PrevLogIndex+1; i++ {
				if rf.log[i].Term == reply.ConflictTerm {
					conflictIndex = i
					break
				}
			}
			reply.ConflictIndex = conflictIndex
		}

		reply.Success = false
	}

	rf.mu.Unlock()
}

func (rf *Raft) sendAppendEntry(server int, args *AppendEntryArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntry", args, reply)
	return ok
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	// command is an empty interface, can hold values of any type

	// TODO: Your code here (4B).

	// take a snapshot of the leaders state
	// if leader, append to log
	// within heartbeats determine which nodes need which logs (based off of volatile indexes)
	// dont need to send append entries here... DO IT IN THE HEARTBEAT - VOLATILE INDEXES
	// just append to log

	rf.mu.Lock()
	isLeader := (rf.currentRole == Leader)
	if isLeader {
		rf.log = append(rf.log, LogEntry{rf.currentTerm, command})
		// rf.persist()
		rf.leaderChannel <- "append"
		rf.logger.Log(1, "leader appended entry")
	}
	index := len(rf.log) - 1
	term := rf.currentTerm
	rf.mu.Unlock()

	if isLeader {
		msg := fmt.Sprintf("Service starting agreement. Terms: (index=%d, term=%d, leader=%t)", index, term, isLeader)
		rf.logger.Log(1, msg)
	}

	return index, term, isLeader
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
	rf.timeoutChannel <- "reset"
	rf.leaderChannel <- "reset"
	rf.logger.Log(1, "tester killed process")
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

func (rf *Raft) ticker() {
	for !rf.killed() {
		// Your code here (4A)
		// Check if a leader election should be started.
		// Figure 4 (if this process has not received a request to vote,
		// it becomes a candidate)

		// TODO: Determine optimal ticker time (related to Hint7)
		// pause for a random amount of time between 50 and 350
		// milliseconds.

		election_timeout_dur := 500 + (rand.Int63() % 250)

		select {
		case res := <-rf.timeoutChannel:
			if res == "reset" {
				continue
			}
		case <-time.After(time.Duration(election_timeout_dur) * time.Millisecond):
			rf.mu.Lock()
			currentRole := rf.currentRole
			rf.mu.Unlock()
			if currentRole != Leader {
				go rf.initiateElection()
			}
		}
	}

	// Empty channels after death - memory safety
	empty := false
	for !empty {
		select {
		case <-rf.timeoutChannel:
		case <-rf.leaderChannel:
		case <-time.After(time.Duration(1000) * time.Millisecond):
			empty = true
			rf.logger.Log(1, "channels have been cleared")
		}
	}
}

func (rf *Raft) heartbeat() {
	heart_rate := 101 // heartbeat interval, Hint6: The tester requires that the leader send heartbeat RPCs no more than ten times per second.
	for !rf.killed() {
		select {
		case res := <-rf.leaderChannel:
			if res == "reset" {
				continue
			} else if res == "append" {
				go rf.appendEntries()
			}
		case <-time.After(time.Duration(heart_rate) * time.Millisecond):
			rf.mu.Lock()
			currentRole := rf.currentRole
			rf.mu.Unlock()
			if currentRole == Leader {
				// Take snapshot of current state
				go rf.appendEntries()
			}
		}
	}
}

func (rf *Raft) appendEntries() {

	rf.mu.Lock()

	if rf.currentRole != Leader {
		rf.mu.Unlock()
		return
	}

	args_arr := make([]AppendEntryArgs, len(rf.peers))
	for i := 0; i < len(rf.peers); i++ {
		if i > len(rf.nextIndex)-1 {
			rf.nextIndex = append(rf.nextIndex, 1) // new node, need to catch up with all entries
		}
		if i != rf.me {
			prevLogIndex := rf.nextIndex[i] - 1
			prevLogTerm := rf.log[prevLogIndex].Term

			args_arr[i].Term = rf.currentTerm
			args_arr[i].LeaderId = rf.me
			args_arr[i].PrevLogIndex = prevLogIndex
			args_arr[i].PrevLogTerm = prevLogTerm
			args_arr[i].Entries = rf.log[rf.nextIndex[i]:len(rf.log)] // will return empty slice (heartbeat) if up to date
			args_arr[i].LeaderCommit = rf.commitIndex
		}
	}

	rf.mu.Unlock()

	for i := 0; i < len(args_arr); i++ {
		if i != rf.me {
			go func(x int, args AppendEntryArgs) {
				// sendRequestVote has an intrinsic timeout (guarenteed return)
				reply := &AppendEntriesReply{}
				rf.sendAppendEntry(x, &args, reply)
				if len(args.Entries) >= 1 {
					// non heartbeat, check indexes
					rf.handleLogAck(x, &args, reply)
				}
			}(i, args_arr[i])
		}
	}

}

func (rf *Raft) handleLogAck(nodeId int, args *AppendEntryArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	msg := fmt.Sprintf("Responding to ack from node: %d", nodeId)
	rf.logger.Log(1, msg)
	if reply.Term == rf.currentTerm && rf.currentRole == Leader {
		if reply.Success {

			rf.nextIndex[nodeId] = args.PrevLogIndex + len(args.Entries) + 1

			// now need to determine if new indexes are committed
			majority := len(rf.peers)/2 + 1
			commitUpTo := rf.commitIndex
			for i := rf.commitIndex + 1; i < len(rf.log); i++ {
				// increment over commit index determine if anything can be committed
				// if index is not commited break.
				count := 1
				for j := 0; j < len(rf.peers); j++ {
					var msg string
					if j != rf.me {
						msg = fmt.Sprintf("NodeId: %d, NextIndex: %d", j, rf.nextIndex[j])
						if rf.nextIndex[j] > i {
							count++
						}
					} else {
						msg = fmt.Sprintf("NodeId: %d, NextIndex: %d", j, len(rf.log))
					}
					rf.logger.Log(1, msg)
				}
				msg := fmt.Sprintf("Majority needed: %d", majority)
				rf.logger.Log(1, msg)
				msg = fmt.Sprintf("Current commit index: %d", rf.commitIndex)
				rf.logger.Log(1, msg)
				if rf.log[i].Term == rf.currentTerm && count >= majority {
					commitUpTo = i
					msg = fmt.Sprintf("Increasing commitUpTo: %d", commitUpTo)
					rf.logger.Log(1, msg)
				}
			}

			// apply commits
			if commitUpTo > rf.commitIndex {
				for i := rf.commitIndex + 1; i <= commitUpTo; i++ {
					rf.commitIndex = i
					rf.persist()
					msg := fmt.Sprintf("Leader increasing commit index. Committing: (index=%d)", rf.commitIndex)
					rf.logger.Log(1, msg)
					rf.applyCh <- ApplyMsg{
						true,
						rf.log[i].Command,
						i,
					}

				}

			}

		} else {
			// need to decrement nextIndex by 1, attempting to find consensus point between logs
			// rf.nextIndex[nodeId]--

			// conflict handling optimization
			rf.nextIndex[nodeId] = reply.ConflictIndex
			for i := len(rf.log) - 1; i >= 0; i-- {
				if rf.log[i].Term == reply.ConflictTerm {
					rf.nextIndex[nodeId] = i + 1
					break
				}
			}

			msg := fmt.Sprintf("Follower rejected appendEntry, Leader decreasing nextIndex of node: %d to %d", nodeId, rf.nextIndex[nodeId])
			rf.logger.Log(1, msg)
		}
	} else if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.currentRole = Follower
		rf.votedFor = -1
		// rf.persist()
		rf.leaderChannel <- "reset"
		rf.timeoutChannel <- "reset"
	}

	rf.mu.Unlock()
}

// Candidates(§5.2):
// On conversion to candidate, start election:
// - Increment current Term
// - Vote for self
// - Reset election timer
// - Send Request Vote RPCs to all other servers
// - If votes received from majority of servers: become leader
// - If AppendEntries RPC received from new leader: convert to
// follower
// - If election timeout elapses: startnewelection
func (rf *Raft) initiateElection() {
	rf.mu.Lock()
	// ensure that node is not leader before continuing
	if rf.currentRole == Leader {
		rf.mu.Unlock()
		return
	}
	rf.logger.Log(1, "election timeout triggered, follower converting to candidate")
	rf.currentTerm++
	rf.currentRole = Candidate
	election_term := rf.currentTerm
	rf.votedFor = rf.me
	// rf.persist()

	lastTerm := rf.log[len(rf.log)-1].Term

	request := &RequestVoteArgs{rf.currentTerm, rf.me, len(rf.log) - 1, lastTerm}
	replies := make([]*RequestVoteReply, len(rf.peers))
	ballotTotal := len(rf.peers)
	rf.mu.Unlock()

	ballotChannel := make(chan bool, ballotTotal)
	for i := 0; i < len(rf.peers); i++ {
		reply := &RequestVoteReply{Term: 0, VoteGranted: false}
		replies[i] = reply
		if i != rf.me {
			go func(x int, ch chan bool) {
				// sendRequestVote has an intrinsic timeout (guarenteed return)
				rf.sendRequestVote(x, request, reply)
				ch <- reply.VoteGranted
			}(i, ballotChannel)
		}
	}

	ballotChannel <- true // vote for self

	majority := ballotTotal/2 + 1
	countedBallots := 0
	votes := 0
	for countedBallots < ballotTotal && votes < majority {
		res := <-ballotChannel
		countedBallots++
		if res {
			votes++
		}
	}

	msg := fmt.Sprintf("election ended. received %d / %d votes ", votes, len(rf.peers))
	rf.logger.Log(1, msg)

	if votes >= majority {
		rf.mu.Lock()
		// ensure that the term has not advanced
		if rf.currentTerm == election_term {
			rf.logger.Log(1, "elected leader - majority vote")
			rf.nextIndex = make([]int, len(rf.peers))
			rf.matchIndex = make([]int, len(rf.peers))
			for i := range rf.nextIndex {
				if i != rf.me {
					// rf.nextIndex[i] = len(rf.log) // leader last log index + 1
					rf.nextIndex[i] = rf.commitIndex + 1
					rf.matchIndex[i] = 0
				}
			}
			rf.currentRole = Leader
			rf.leaderChannel <- "append"
		} else {
			rf.logger.Log(1, "lost election - expired election")
		}
		rf.mu.Unlock()
	} else {
		rf.logger.Log(1, "lost election - non-majority vote")
	}
	rf.timeoutChannel <- "reset"
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.logger = logger.NewLogger(me+1, true, fmt.Sprintf("raft-%d", me), constants.RaftLoggingMap)

	// TODO: Your initialization code here (4A, 4B, 4C).
	rf.currentTerm = 0
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.currentRole = Follower
	rf.timeoutChannel = make(chan string, 20)
	rf.leaderChannel = make(chan string, 20)
	rf.log = append(rf.log, LogEntry{0, nil})
	rf.applyCh = applyCh

	// initialize from state persisted before a crash
	rf.readPersist()

	rf.logger.Log(constants.LogRaftStart, "Raft server started")

	// Hint 3:
	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.heartbeat()

	return rf
}
