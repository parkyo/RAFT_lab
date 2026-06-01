package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	//	"bytes"
	"math/rand"
	"sync"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type ServerState int

const (
	Follower ServerState = iota
	Candidate
	Leader
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

	// persistent states
	currentTerm int
	votedFor    int
	log         []LogEntry

	// volatile states
	commitIndex int
	lastApplied int
	state       ServerState

	appendEntriesCh chan struct{}
	requestVotesCh  chan struct{}

	// leader's volatile states
	nextIndex  []int
	matchIndex []int
}

type LogEntry struct {
	Command any
	Term    int
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	// Your code here (3A).
	isLeader := rf.state == Leader

	return rf.currentTerm, isLeader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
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
	// Your code here (3C).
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

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int
	CandidateId  int
	LastLogindex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	logLen := len(rf.log)
	if args.Term < rf.currentTerm {
		reply.VoteGranted = false
		return

	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		reply.Term = rf.currentTerm
		rf.votedFor = -1

		rf.state = Follower

	}

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) &&
		(logLen == 0 || rf.log[logLen-1].Term == args.LastLogTerm) {
		rf.votedFor = args.CandidateId

		select {
		case rf.requestVotesCh <- struct{}{}:
		default:
		}
		reply.VoteGranted = true

	} else {
		reply.VoteGranted = false
	}

}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm ||
		(len(args.Entries) > 0 && args.PrevLogIndex >= 0 &&
			args.Entries[args.PrevLogIndex].Term == args.PrevLogTerm) {
		reply.Success = false
	} else {
		rf.state = Follower
		reply.Success = true
		rf.currentTerm = args.Term
		// multiple AE's may arrive and block the send. No need to send duplicate
		select {
		case rf.appendEntriesCh <- struct{}{}:
		default:
		}
	}
	reply.Term = rf.currentTerm

}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)

	return ok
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

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).

	return index, term, isLeader
}

func (rf *Raft) ticker() {
	for true {
		// Your code here (3A)
		// Check if a leader election should be started.

		// pause for a random amount of time between 50 and 350
		// milliseconds.
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)

		select {
		case <-rf.appendEntriesCh:
		case <-rf.requestVotesCh:
		default:
			rf.mu.Lock()
			rf.currentTerm += 1
			rf.votedFor = rf.me
			rf.state = Candidate
			electionTerm := rf.currentTerm

			lastIndex := max(len(rf.log)-1, 0)
			lastTerm := 0
			if lastIndex > 0 {
				lastTerm = rf.log[lastIndex].Term
			}

			peers := rf.peers
			type voteResult struct {
				ok    bool
				reply RequestVoteReply
			}
			replies := make(chan voteResult, len(peers)-1)

			rf.mu.Unlock()
			votes := 1
			for i := range peers {
				if i == rf.me {
					continue
				}

				go func(server int) {
					var reply RequestVoteReply
					ok := rf.sendRequestVote(server, &RequestVoteArgs{
						Term:         electionTerm,
						CandidateId:  rf.me,
						LastLogindex: lastIndex,
						LastLogTerm:  lastTerm,
					}, &reply)
					replies <- voteResult{ok: ok, reply: reply}
				}(i)

			}

			for i := 0; i < len(peers)-1; i++ {
				result := <-replies
				if result.ok && result.reply.VoteGranted {
					votes++
				}
				if votes >= len(peers)/2+1 {
					break
				}
			}

			rf.mu.Lock()
			if votes >= len(peers)/2+1 &&
				rf.currentTerm == electionTerm &&
				rf.state == Candidate {
				rf.state = Leader
				for range rf.peers {
					rf.nextIndex = append(rf.nextIndex, len(rf.log))
				}
				rf.mu.Unlock()
				go rf.heartBeats()
				continue
			}

			if rf.currentTerm == electionTerm && rf.state == Candidate {
				rf.state = Follower
				rf.votedFor = -1 // set the votedFor back to null if lost the election
			}
			rf.mu.Unlock()
		}

	}
}

func (rf *Raft) heartBeats() {
	for true {
		rf.mu.Lock()
		if rf.state != Leader {
			rf.mu.Unlock()
			return
		}

		peers := rf.peers

		rf.mu.Unlock()

		type appendEntriesResult struct {
			server int
			ok     bool
			reply  AppendEntriesReply
		}
		replies := make(chan appendEntriesResult, len(peers)-1)

		for i := range peers {
			rf.mu.Lock()

			if i == rf.me {
				rf.mu.Unlock()
				continue
			}
			prevLogIndex := rf.nextIndex[i] - 1
			prevLogTerm := 0
			if prevLogIndex >= 0 {
				prevLogTerm = rf.log[prevLogIndex].Term
			}

			args := AppendEntriesArgs{
				Term:         rf.currentTerm,
				LeaderId:     rf.me,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm, // follower verifies if it matches to the follower's
				Entries:      []LogEntry{},
				LeaderCommit: rf.commitIndex,
			}
			rf.mu.Unlock()

			go func(server int, args AppendEntriesArgs) {
				var reply AppendEntriesReply
				ok := rf.sendAppendEntries(server, &args, &reply)
				replies <- appendEntriesResult{
					server: server,
					ok:     ok,
					reply:  reply,
				}
			}(i, args)
		}

		for i := 0; i < len(peers)-1; i++ {
			result := <-replies
			rf.mu.Lock()
			if result.ok && result.reply.Term > rf.currentTerm {
				rf.currentTerm = result.reply.Term
				rf.state = Follower
				rf.mu.Unlock()
				return

			}
			// else if result.ok && result.reply.Success {
			// 	rf.nextIndex[result.server] += 1
			// }
			rf.mu.Unlock()
		}

		time.Sleep(time.Duration(50) * time.Millisecond)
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
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {

	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.votedFor = -1
	rf.state = Follower

	// Your initialization code here (3A, 3B, 3C).
	rf.appendEntriesCh = make(chan struct{}, 1)
	rf.requestVotesCh = make(chan struct{}, 1)

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()

	return rf
}
