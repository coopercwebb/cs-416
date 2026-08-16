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

	// Persistent state
	currentTerm int // atomic
	votedFor    int // atomic, -1 represents no vote
	log         []logEntry

	// Channels
	timeoutChannel chan string
	leaderChannel  chan string
	state          int // atomic (follower, candidate, leader)

	// Volatile state on Servers
	commitIndex int // index of highest log entry known to be committed (initialized to 0,increases monotonically)
	lastApplied int // index of highest log entry applied to state machine (initialized to 0, increases monotonically)

	// Volatile State on Leaders
	nextIndex  []uint32
	matchIndex []uint32
}

// state types
const (
	Follower int = iota
	Candidate
	Leader
)

// logentries; each entry contains command
// for state machine, and term when entry
// was received by leader (firstindex is 1)
type logEntry struct {
	// TODO: command for state machine
	term int // term when received
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	// TODO: Your code here (4A).
	rf.mu.Lock()
	currentTerm := rf.currentTerm
	isLeader := (rf.state == Leader)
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
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (4C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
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

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		rf.mu.Unlock()
		rf.logger.Log(1, "vote denied, term < currentTerm")
		return
	}

	// If RPC request or response contains termT>currentTerm:
	// set currentTerm=T, convert to follower (§5.1)
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = args.CandidateId
	}

	if rf.votedFor == -1 || rf.votedFor == args.CandidateId {
		// TODO: check if candidates log is up to date
		rf.state = Follower
		reply.Term = rf.currentTerm
		reply.VoteGranted = true
		rf.timeoutChannel <- "reset"
		rf.leaderChannel <- "reset"
		rf.logger.Log(1, "vote granted")
	} else {
		rf.logger.Log(1, "vote denied, candidate or already voted")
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
	Term         int // leader's term
	LeaderId     int // so followers can redirect clients
	PrevLogIndex int // index of log entry immediately preceding new ones
	PrevLogTerm  int // term of prevLogIndex entry
	// Entries      []logEntry // log entries to store (empty for heartbeat)
	LeaderCommit int // leader's commit index
}

// field names must start with capital letters!
type AppendEntriesReply struct {
	Term    int  // currentTerm, for leader to update itself
	Success bool // true if follower contained entry matching prevLogIndex and prevLogTerm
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
	if args.Term < rf.currentTerm {
		// len(rf.log) <= args.PrevLogIndex ||
		// rf.log[args.PrevLogIndex].term != args.PrevLogTerm {
		reply.Success = false
		reply.Term = rf.currentTerm
		rf.mu.Unlock()
		msg := fmt.Sprintf("received request to append entry from old leader (node: %d, term: %d), ignoring...", args.LeaderId, args.Term)
		rf.logger.Log(1, msg)
		return
	}

	// heartbeat from current or future term leader
	msg := fmt.Sprintf("received heartbeat from leader %d, term %d", args.LeaderId, args.Term)
	rf.logger.Log(1, msg)
	rf.currentTerm = args.Term
	rf.state = Follower
	rf.timeoutChannel <- "reset"
	rf.leaderChannel <- "reset"
	reply.Success = true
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
	index := -1
	term := -1
	isLeader := true

	// Your code here (4B).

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
		// TODO: Your code here (4A)
		// Check if a leader election should be started.
		// Figure 4 (if this process has not received a request to vote,
		// it becomes a candidate)

		// TODO: Determine optimal ticker time (related to Hint7)
		// pause for a random amount of time between 50 and 350
		// milliseconds.

		election_timeout_dur := 1000 + (rand.Int63() % 250)

		select {
		case res := <-rf.timeoutChannel:
			if res == "reset" {
				continue
			}
		case <-time.After(time.Duration(election_timeout_dur) * time.Millisecond):
			if rf.state != Leader {
				go rf.initiateElection()
			}
		}
	}

	// Empty timeoutChannel after death - memory safety
	emptyChannel(rf.timeoutChannel)
}

func emptyChannel(ch chan string) {
	empty := false
	for !empty {
		select {
		case <-ch:
		case <-time.After(time.Duration(1000) * time.Millisecond):
			empty = true
		}
	}
}

func (rf *Raft) appendEntries(entries []logEntry) {
	var wg sync.WaitGroup
	replies := make([]*AppendEntriesReply, len(rf.peers))
	rf.mu.Lock()
	// ensure that node is leader before continuing
	if rf.state != Leader {
		rf.mu.Unlock()
		return
	}
	args := &AppendEntryArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: rf.log[len(rf.log)-1].term,
		// Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	for i := 0; i < len(rf.peers); i++ {

		reply := &AppendEntriesReply{Term: 0, Success: false}
		replies[i] = reply
		if i != rf.me {
			wg.Add(1)
			go func(x int) {
				defer wg.Done()
				// sendRequestVote has an intrinsic timeout (guarenteed return)
				rf.sendAppendEntry(x, args, reply)
			}(i)
		}
	}
	wg.Wait()
}

func (rf *Raft) heartbeat() {
	heart_rate := 200 // heartbeat interval, Hint6: The tester requires that the leader send heartbeat RPCs no more than ten times per second.
	for !rf.killed() {
		select {
		case res := <-rf.leaderChannel:
			if res == "reset" {
				continue
			} else if res == "beat" {
				go rf.appendEntries([]logEntry{})
			}
		case <-time.After(time.Duration(heart_rate) * time.Millisecond):
			// rf.logger.Log(1, "leader heartbeat")
			if rf.state == Leader {
				go rf.appendEntries([]logEntry{})
			}
		}
	}
	// Empty leaderChannel after death - memory safety
	emptyChannel(rf.leaderChannel)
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
	// TODO: determine if rf.me is a proper id (index into peer array, but is it constant with node changes?)
	rf.mu.Lock()
	// ensure that node is follower before continuing
	if rf.state == Leader {
		rf.mu.Unlock()
		return
	}
	rf.logger.Log(1, "election timeout triggered, follower converting to candidate")
	rf.currentTerm++ // Increment current Term
	rf.votedFor = rf.me
	election_term := rf.currentTerm
	rf.state = Candidate
	request := &RequestVoteArgs{rf.currentTerm, rf.me, rf.commitIndex, rf.log[rf.commitIndex].term}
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
			rf.state = Leader
			rf.leaderChannel <- "beat"
			rf.timeoutChannel <- "reset"
		} else {
			rf.logger.Log(1, "lost election - expired election")
		}
		rf.mu.Unlock()
	} else {
		rf.logger.Log(1, "lost election - non-majority vote")
	}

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
	rf.state = Follower
	rf.timeoutChannel = make(chan string, 20) // insertion will block if more than 1 item is added to buffer
	rf.leaderChannel = make(chan string, 20)
	rf.log = append(rf.log, logEntry{term: 1})

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	rf.logger.Log(constants.LogRaftStart, "Raft server started")

	// Hint 3:
	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.heartbeat()

	return rf
}
