package storage

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"sync"
)

type QuorumCoordinator struct {
	Ring        *HashRing
	Replicas    int // N
	WriteQuorum int // W
	ReadQuorum  int // R
}

func NewQuorumCoordinator(ring *HashRing) *QuorumCoordinator {
	return &QuorumCoordinator{
		Ring:        ring,
		Replicas:    3,
		WriteQuorum: 2,
		ReadQuorum:  2,
	}
}

func (qc *QuorumCoordinator) PutObject(bucket, key string, data []byte) error {
	fullKey := bucket + "/" + key
	nodes, err := qc.Ring.GetReplicationNodes(fullKey, qc.Replicas)
	if err != nil {
		return err
	}

	var successCount int
	var mu sync.Mutex
	var wg sync.WaitGroup

	for _, addr := range nodes {
		wg.Add(1)
		go func(nodeAddr string) {
			defer wg.Done()
			url := fmt.Sprintf("%s/v1/storage/%s/%s", nodeAddr, bucket, key)
			req, err := http.NewRequest(http.MethodPut, url, bytes.NewReader(data))
			if err != nil {
				return
			}
			resp, err := http.DefaultClient.Do(req)
			if err == nil && resp.StatusCode == http.StatusOK {
				mu.Lock()
				successCount++
				mu.Unlock()
				resp.Body.Close()
			}
		}(addr)
	}
	wg.Wait()

	if successCount >= qc.WriteQuorum {
		return nil
	}
	return fmt.Errorf("write failed: achieved %d/%d quorum", successCount, qc.WriteQuorum)
}

func (qc *QuorumCoordinator) GetObject(bucket, key string) ([]byte, error) {
	fullKey := bucket + "/" + key
	nodes, err := qc.Ring.GetReplicationNodes(fullKey, qc.Replicas)
	if err != nil {
		return nil, err
	}

	type readResult struct {
		data []byte
		err  error
	}

	ch := make(chan readResult, len(nodes))
	for _, addr := range nodes {
		go func(nodeAddr string) {
			url := fmt.Sprintf("%s/v1/storage/%s/%s", nodeAddr, bucket, key)
			resp, err := http.Get(url)
			if err != nil || resp.StatusCode != http.StatusOK {
				ch <- readResult{nil, fmt.Errorf("read error")}
				return
			}
			defer resp.Body.Close()
			b, _ := io.ReadAll(resp.Body)
			ch <- readResult{b, nil}
		}(addr)
	}

	for i := 0; i < len(nodes); i++ {
		res := <-ch
		if res.err == nil && len(res.data) > 0 {
			return res.data, nil
		}
	}
	return nil, fmt.Errorf("object not found or quorum read failed")
}
