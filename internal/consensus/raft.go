package consensus

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"time"
)

type NodeRole string

const (
	RoleFollower  NodeRole = "FOLLOWER"
	RoleCandidate NodeRole = "CANDIDATE"
	RoleLeader    NodeRole = "LEADER"
)

type LogEntry struct {
	Index   int    `json:"index"`
	Term    int    `json:"term"`
	Command string `json:"command"`
}

type RequestVoteArgs struct {
	Term         int    `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex int    `json:"last_log_index"`
	LastLogTerm  int    `json:"last_log_term"`
}

type RequestVoteReply struct {
	Term        int  `json:"term"`
	VoteGranted bool `json:"vote_granted"`
}

type AppendEntriesArgs struct {
	Term         int        `json:"term"`
	LeaderID     string     `json:"leader_id"`
	PrevLogIndex int        `json:"prev_log_index"`
	PrevLogTerm  int        `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit int        `json:"leader_commit"`
}

type AppendEntriesReply struct {
	Term    int  `json:"term"`
	Success bool `json:"success"`
}

type RaftNode struct {
	NodeID      string
	PeerAddrs   map[string]string // id -> http://host:port
	CurrentTerm int
	VotedFor    string
	Role        NodeRole
	Log         []LogEntry
	CommitIndex int
	LastApplied int

	heartbeatReset chan struct{}
	applyCh        chan LogEntry
	mu             sync.RWMutex
	stopCh         chan struct{}
}

func NewRaftNode(nodeID string, peerAddrs map[string]string, applyCh chan LogEntry) *RaftNode {
	rn := &RaftNode{
		NodeID:         nodeID,
		PeerAddrs:      peerAddrs,
		CurrentTerm:    0,
		VotedFor:       "",
		Role:           RoleFollower,
		Log:            make([]LogEntry, 0),
		CommitIndex:    0,
		LastApplied:    0,
		heartbeatReset: make(chan struct{}, 1),
		applyCh:        applyCh,
		stopCh:         make(chan struct{}),
	}
	// Initial dummy entry at index 0
	rn.Log = append(rn.Log, LogEntry{Index: 0, Term: 0, Command: "INIT"})
	return rn
}

func (rn *RaftNode) Start() {
	go rn.runElectionLoop()
}

func (rn *RaftNode) Stop() {
	close(rn.stopCh)
}

func (rn *RaftNode) resetTimer() {
	select {
	case rn.heartbeatReset <- struct{}{}:
	default:
	}
}

func (rn *RaftNode) runElectionLoop() {
	for {
		// Randomized timeout: 250 - 450ms
		timeout := time.Duration(250+rand.Intn(200)) * time.Millisecond
		select {
		case <-rn.stopCh:
			return
		case <-time.After(timeout):
			rn.mu.Lock()
			if rn.Role != RoleLeader {
				rn.startElection()
			}
			rn.mu.Unlock()
		case <-rn.heartbeatReset:
			// Heartbeat received, reset timeout
		}
	}
}

func (rn *RaftNode) startElection() {
	rn.Role = RoleCandidate
	rn.CurrentTerm++
	rn.VotedFor = rn.NodeID
	votesReceived := 1
	term := rn.CurrentTerm
	lastLog := rn.Log[len(rn.Log)-1]

	peers := make(map[string]string)
	for k, v := range rn.PeerAddrs {
		peers[k] = v
	}

	go func(currentTerm int, last LogEntry) {
		var voteMu sync.Mutex
		for peerID, addr := range peers {
			if peerID == rn.NodeID {
				continue
			}
			go func(pID, pAddr string) {
				args := RequestVoteArgs{
					Term:         currentTerm,
					CandidateID:  rn.NodeID,
					LastLogIndex: last.Index,
					LastLogTerm:  last.Term,
				}
				body, _ := json.Marshal(args)
				resp, err := http.Post(pAddr+"/v1/raft/request_vote", "application/json", bytes.NewBuffer(body))
				if err != nil {
					return
				}
				defer resp.Body.Close()

				var reply RequestVoteReply
				if err := json.NewDecoder(resp.Body).Decode(&reply); err == nil {
					rn.mu.Lock()
					defer rn.mu.Unlock()

					if reply.Term > rn.CurrentTerm {
						rn.CurrentTerm = reply.Term
						rn.Role = RoleFollower
						rn.VotedFor = ""
						rn.resetTimer()
						return
					}

					if rn.Role == RoleCandidate && reply.VoteGranted && reply.Term == rn.CurrentTerm {
						voteMu.Lock()
						votesReceived++
						totalNodes := len(rn.PeerAddrs)
						if votesReceived > totalNodes/2 {
							rn.Role = RoleLeader
							go rn.runLeaderHeartbeats()
						}
						voteMu.Unlock()
					}
				}
			}(peerID, addr)
		}
	}(term, lastLog)
}

func (rn *RaftNode) runLeaderHeartbeats() {
	ticker := time.NewTicker(80 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-rn.stopCh:
			return
		case <-ticker.C:
			rn.mu.RLock()
			if rn.Role != RoleLeader {
				rn.mu.RUnlock()
				return
			}
			term := rn.CurrentTerm
			commit := rn.CommitIndex
			lastLog := rn.Log[len(rn.Log)-1]
			peers := rn.PeerAddrs
			rn.mu.RUnlock()

			for peerID, addr := range peers {
				if peerID == rn.NodeID {
					continue
				}
				go func(pAddr string) {
					args := AppendEntriesArgs{
						Term:         term,
						LeaderID:     rn.NodeID,
						PrevLogIndex: lastLog.Index,
						PrevLogTerm:  lastLog.Term,
						Entries:      nil, // pure heartbeat
						LeaderCommit: commit,
					}
					b, _ := json.Marshal(args)
					resp, err := http.Post(pAddr+"/v1/raft/append_entries", "application/json", bytes.NewBuffer(b))
					if err == nil {
						resp.Body.Close()
					}
				}(addr)
			}
		}
	}
}

func (rn *RaftNode) Propose(command string) (bool, error) {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if rn.Role != RoleLeader {
		return false, fmt.Errorf("node %s is not leader (current role: %s)", rn.NodeID, rn.Role)
	}

	newEntry := LogEntry{
		Index:   len(rn.Log),
		Term:    rn.CurrentTerm,
		Command: command,
	}
	rn.Log = append(rn.Log, newEntry)

	// Replicate to quorum
	successCount := 1
	var repMu sync.Mutex
	var wg sync.WaitGroup

	for peerID, addr := range rn.PeerAddrs {
		if peerID == rn.NodeID {
			continue
		}
		wg.Add(1)
		go func(pAddr string) {
			defer wg.Done()
			args := AppendEntriesArgs{
				Term:         newEntry.Term,
				LeaderID:     rn.NodeID,
				PrevLogIndex: newEntry.Index - 1,
				PrevLogTerm:  rn.Log[newEntry.Index-1].Term,
				Entries:      []LogEntry{newEntry},
				LeaderCommit: rn.CommitIndex,
			}
			b, _ := json.Marshal(args)
			resp, err := http.Post(pAddr+"/v1/raft/append_entries", "application/json", bytes.NewBuffer(b))
			if err != nil {
				return
			}
			defer resp.Body.Close()

			var reply AppendEntriesReply
			if err := json.NewDecoder(resp.Body).Decode(&reply); err == nil && reply.Success {
				repMu.Lock()
				successCount++
				repMu.Unlock()
			}
		}(addr)
	}
	wg.Wait()

	if successCount > len(rn.PeerAddrs)/2 {
		rn.CommitIndex = newEntry.Index
		if rn.applyCh != nil {
			rn.applyCh <- newEntry
		}
		return true, nil
	}

	return false, fmt.Errorf("failed to reach quorum")
}

func (rn *RaftNode) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if args.Term > rn.CurrentTerm {
		rn.CurrentTerm = args.Term
		rn.Role = RoleFollower
		rn.VotedFor = ""
	}

	reply := RequestVoteReply{
		Term:        rn.CurrentTerm,
		VoteGranted: false,
	}

	if (rn.VotedFor == "" || rn.VotedFor == args.CandidateID) && args.Term == rn.CurrentTerm {
		reply.VoteGranted = true
		rn.VotedFor = args.CandidateID
		rn.resetTimer()
	}

	return reply
}

func (rn *RaftNode) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	reply := AppendEntriesReply{
		Term:    rn.CurrentTerm,
		Success: false,
	}

	if args.Term < rn.CurrentTerm {
		return reply
	}

	if args.Term > rn.CurrentTerm || rn.Role == RoleCandidate {
		rn.CurrentTerm = args.Term
		rn.Role = RoleFollower
		rn.VotedFor = ""
	}

	rn.resetTimer()

	if len(args.Entries) > 0 {
		for _, entry := range args.Entries {
			if entry.Index >= len(rn.Log) {
				rn.Log = append(rn.Log, entry)
			} else {
				rn.Log[entry.Index] = entry
			}
			if rn.applyCh != nil {
				rn.applyCh <- entry
			}
		}
	}

	if args.LeaderCommit > rn.CommitIndex {
		rn.CommitIndex = args.LeaderCommit
	}

	reply.Success = true
	return reply
}

func (rn *RaftNode) GetState() (string, int, NodeRole) {
	rn.mu.RLock()
	defer rn.mu.RUnlock()
	return rn.NodeID, rn.CurrentTerm, rn.Role
}
