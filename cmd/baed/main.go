package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/mouli/bae/internal/consensus"
	"github.com/mouli/bae/internal/control"
	"github.com/mouli/bae/internal/storage"
)

var (
	raftNode  *consensus.RaftNode
	store     *storage.Store
	scheduler *control.Scheduler
	dbConn    *sql.DB
)

func main() {
	if len(os.Args) < 4 {
		fmt.Println("Usage: baed <node-id> <http-port> <peers-comma-separated-id=url>")
		fmt.Println("Example: baed c1 8080 c1=http://127.0.0.1:8080,c2=http://127.0.0.1:8081,c3=http://127.0.0.1:8082")
		os.Exit(1)
	}

	nodeID := os.Args[1]
	port, _ := strconv.Atoi(os.Args[2])
	peersRaw := os.Args[3]

	peerMap := make(map[string]string)
	for _, pair := range strings.Split(peersRaw, ",") {
		parts := strings.SplitN(pair, "=", 2)
		if len(parts) == 2 {
			peerMap[parts[0]] = parts[1]
		}
	}

	dataDir := filepath.Join("data/control", nodeID)
	_ = os.MkdirAll(dataDir, 0755)

	var err error
	dbConn, err = sql.Open("sqlite3", filepath.Join(dataDir, "control.db"))
	if err != nil {
		fmt.Printf("DB error: %v\n", err)
		os.Exit(1)
	}

	store, _ = storage.NewStore(filepath.Join(dataDir, "control.db"))
	scheduler, _ = control.NewScheduler(dbConn)

	applyCh := make(chan consensus.LogEntry, 100)
	raftNode = consensus.NewRaftNode(nodeID, peerMap, applyCh)
	raftNode.Start()

	// Apply committed Raft entries into local State Machine
	go func() {
		for entry := range applyCh {
			if entry.Command != "INIT" {
				fmt.Printf("[%s] State Machine committed Log #%d: %s\n", nodeID, entry.Index, entry.Command)
			}
		}
	}()

	mux := http.NewServeMux()

	// Raft Internal RPCs
	mux.HandleFunc("/v1/raft/request_vote", handleRequestVote)
	mux.HandleFunc("/v1/raft/append_entries", handleAppendEntries)
	mux.HandleFunc("/v1/raft/status", handleRaftStatus)

	// Control Plane API (Raft Replicated)
	mux.HandleFunc("/v1/cluster/propose", handlePropose)
	mux.HandleFunc("/v1/nodes", handleListNodes)
	mux.HandleFunc("/v1/nodes/heartbeat", handleNodeHeartbeat)

	fmt.Printf("[%s] baed control node listening on :%d\n", nodeID, port)
	if err := http.ListenAndServe(fmt.Sprintf("0.0.0.0:%d", port), mux); err != nil {
		fmt.Printf("[%s] Server failed: %v\n", nodeID, err)
	}
}

func handleRequestVote(w http.ResponseWriter, r *http.Request) {
	var args consensus.RequestVoteArgs
	_ = json.NewDecoder(r.Body).Decode(&args)
	reply := raftNode.HandleRequestVote(args)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(reply)
}

func handleAppendEntries(w http.ResponseWriter, r *http.Request) {
	var args consensus.AppendEntriesArgs
	_ = json.NewDecoder(r.Body).Decode(&args)
	reply := raftNode.HandleAppendEntries(args)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(reply)
}

func handleRaftStatus(w http.ResponseWriter, r *http.Request) {
	id, term, role := raftNode.GetState()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"node_id": id,
		"term":    term,
		"role":    role,
	})
}

func handlePropose(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", 405)
		return
	}

	var req struct {
		Command string `json:"command"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)

	ok, err := raftNode.Propose(req.Command)
	if !ok || err != nil {
		http.Error(w, fmt.Sprintf(`{"error": "%v"}`, err), http.StatusBadGateway)
		return
	}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "committed", "command": req.Command})
}

func handleNodeHeartbeat(w http.ResponseWriter, r *http.Request) {
	var node control.NodeRecord
	_ = json.NewDecoder(r.Body).Decode(&node)
	_ = scheduler.RegisterOrHeartbeat(node)
	w.WriteHeader(http.StatusOK)
}

func handleListNodes(w http.ResponseWriter, r *http.Request) {
	nodes, err := scheduler.ListNodes()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(nodes)
}
