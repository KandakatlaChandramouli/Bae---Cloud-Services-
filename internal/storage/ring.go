package storage

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"
	"sync"
)

type HashRing struct {
	vnodes     int               // Virtual nodes per real node
	ring       []uint32          // Sorted hash ring
	vnodeToNode map[uint32]string // Hash -> Real Node ID
	nodeAddrs  map[string]string // Node ID -> HTTP Address
	mu         sync.RWMutex
}

func NewHashRing(vnodes int) *HashRing {
	if vnodes <= 0 {
		vnodes = 64
	}
	return &HashRing{
		vnodes:      vnodes,
		ring:        make([]uint32, 0),
		vnodeToNode: make(map[uint32]string),
		nodeAddrs:   make(map[string]string),
	}
}

func hashKey(key string) uint32 {
	h := sha256.Sum256([]byte(key))
	return binary.BigEndian.Uint32(h[:4])
}

func (hr *HashRing) AddNode(nodeID, addr string) {
	hr.mu.Lock()
	defer hr.mu.Unlock()

	hr.nodeAddrs[nodeID] = addr
	for i := 0; i < hr.vnodes; i++ {
		vKey := nodeID + "#" + strconv.Itoa(i)
		h := hashKey(vKey)
		hr.ring = append(hr.ring, h)
		hr.vnodeToNode[h] = nodeID
	}
	sort.Slice(hr.ring, func(i, j int) bool { return hr.ring[i] < hr.ring[j] })
}

// GetReplicationNodes returns N distinct physical nodes for a given key
func (hr *HashRing) GetReplicationNodes(key string, n int) ([]string, error) {
	hr.mu.RLock()
	defer hr.mu.RUnlock()

	if len(hr.nodeAddrs) == 0 {
		return nil, fmt.Errorf("no storage nodes in ring")
	}

	h := hashKey(key)
	idx := sort.Search(len(hr.ring), func(i int) bool { return hr.ring[i] >= h })
	if idx == len(hr.ring) {
		idx = 0
	}

	selected := make([]string, 0, n)
	seen := make(map[string]bool)

	for i := 0; i < len(hr.ring); i++ {
		currIdx := (idx + i) % len(hr.ring)
		nodeID := hr.vnodeToNode[hr.ring[currIdx]]
		if !seen[nodeID] {
			seen[nodeID] = true
			selected = append(selected, hr.nodeAddrs[nodeID])
			if len(selected) == n {
				break
			}
		}
	}
	return selected, nil
}
