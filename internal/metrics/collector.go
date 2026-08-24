package metrics

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type MetricPoint struct {
	InstanceID string    `json:"instance_id"`
	Timestamp  time.Time `json:"timestamp"`
	MemoryUsed int64     `json:"memory_bytes_used"`
	CPUUsageUS int64     `json:"cpu_usage_usec"`
}

type Collector struct {
	history map[string][]MetricPoint
	mu      sync.RWMutex
}

func NewCollector() *Collector {
	return &Collector{
		history: make(map[string][]MetricPoint),
	}
}

func (c *Collector) Record(instanceID string) (*MetricPoint, error) {
	cgroupPath := filepath.Join("/sys/fs/cgroup/bae", instanceID)
	if _, err := os.Stat(cgroupPath); os.IsNotExist(err) {
		return nil, fmt.Errorf("instance cgroup does not exist")
	}

	// 1. Read Memory Usage (cgroups v2)
	memBytes, _ := os.ReadFile(filepath.Join(cgroupPath, "memory.current"))
	memVal, _ := strconv.ParseInt(strings.TrimSpace(string(memBytes)), 10, 64)

	// 2. Read CPU Usage (usec from cpu.stat)
	var cpuUsageUS int64
	cpuFile, err := os.Open(filepath.Join(cgroupPath, "cpu.stat"))
	if err == nil {
		scanner := bufio.NewScanner(cpuFile)
		for scanner.Scan() {
			fields := strings.Fields(scanner.Text())
			if len(fields) == 2 && fields[0] == "usage_usec" {
				cpuUsageUS, _ = strconv.ParseInt(fields[1], 10, 64)
				break
			}
		}
		_ = cpuFile.Close()
	}

	point := MetricPoint{
		InstanceID: instanceID,
		Timestamp:  time.Now(),
		MemoryUsed: memVal,
		CPUUsageUS: cpuUsageUS,
	}

	c.mu.Lock()
	c.history[instanceID] = append(c.history[instanceID], point)
	if len(c.history[instanceID]) > 100 {
		c.history[instanceID] = c.history[instanceID][1:] // keep sliding window of 100 points
	}
	c.mu.Unlock()

	return &point, nil
}

func (c *Collector) GetMetrics(instanceID string) []MetricPoint {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.history[instanceID]
}
