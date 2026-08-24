package control

import (
	"database/sql"
	"fmt"
	"sync"
	"time"
)

type NodeRecord struct {
	ID            string    `json:"id"`
	Address       string    `json:"address"`
	TotalMemoryMB int64     `json:"total_memory_mb"`
	UsedMemoryMB  int64     `json:"used_memory_mb"`
	TotalCPUs     int       `json:"total_cpus"`
	Status        string    `json:"status"` // READY, UNHEALTHY
	LastHeartbeat time.Time `json:"last_heartbeat"`
}

type Scheduler struct {
	db *sql.DB
	mu sync.RWMutex
}

func NewScheduler(db *sql.DB) (*Scheduler, error) {
	query := `
	CREATE TABLE IF NOT EXISTS cluster_nodes (
		id TEXT PRIMARY KEY,
		address TEXT,
		total_memory_mb INTEGER,
		used_memory_mb INTEGER,
		total_cpus INTEGER,
		status TEXT,
		last_heartbeat DATETIME
	);`
	if _, err := db.Exec(query); err != nil {
		return nil, err
	}
	return &Scheduler{db: db}, nil
}

func (s *Scheduler) RegisterOrHeartbeat(node NodeRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	query := `
	INSERT INTO cluster_nodes (id, address, total_memory_mb, used_memory_mb, total_cpus, status, last_heartbeat)
	VALUES (?, ?, ?, ?, ?, 'READY', ?)
	ON CONFLICT(id) DO UPDATE SET
		address = excluded.address,
		used_memory_mb = excluded.used_memory_mb,
		status = 'READY',
		last_heartbeat = excluded.last_heartbeat;`
	_, err := s.db.Exec(query, node.ID, node.Address, node.TotalMemoryMB, node.UsedMemoryMB, node.TotalCPUs, time.Now())
	return err
}

func (s *Scheduler) ListNodes() ([]NodeRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rows, err := s.db.Query(`SELECT id, address, total_memory_mb, used_memory_mb, total_cpus, status, last_heartbeat FROM cluster_nodes`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var nodes []NodeRecord
	for rows.Next() {
		var n NodeRecord
		if err := rows.Scan(&n.ID, &n.Address, &n.TotalMemoryMB, &n.UsedMemoryMB, &n.TotalCPUs, &n.Status, &n.LastHeartbeat); err != nil {
			return nil, err
		}
		// Mark unhealthy if no heartbeat in last 6 seconds
		if time.Since(n.LastHeartbeat) > 6*time.Second {
			n.Status = "UNHEALTHY"
		}
		nodes = append(nodes, n)
	}
	return nodes, nil
}

// SelectNode finds the least-loaded healthy node with sufficient memory
func (s *Scheduler) SelectNode(requiredMemMB int64) (*NodeRecord, error) {
	nodes, err := s.ListNodes()
	if err != nil {
		return nil, err
	}

	var bestNode *NodeRecord
	var minLoadRatio float64 = 2.0 // > 1.0 sentinel

	for i := range nodes {
		n := nodes[i]
		if n.Status != "READY" {
			continue
		}
		available := n.TotalMemoryMB - n.UsedMemoryMB
		if available >= requiredMemMB {
			loadRatio := float64(n.UsedMemoryMB) / float64(n.TotalMemoryMB)
			if loadRatio < minLoadRatio {
				minLoadRatio = loadRatio
				bestNode = &nodes[i]
			}
		}
	}

	if bestNode == nil {
		return nil, fmt.Errorf("scheduling failed: no healthy node with %d MB free capacity", requiredMemMB)
	}
	return bestNode, nil
}
