package control

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/mouli/bae/internal/network"
	"github.com/mouli/bae/internal/runtime"
	"github.com/mouli/bae/internal/storage"
)

type ResourceKind string

const (
	KindInstance ResourceKind = "Instance"
)

type InstanceSpec struct {
	Name     string `json:"name"`
	MemoryMB int64  `json:"memory_mb"`
	CPUQuota int64  `json:"cpu_quota"`
	Replicas int    `json:"replicas"`
}

type DesiredResource struct {
	ID        string          `json:"id"`
	Kind      ResourceKind    `json:"kind"`
	SpecJSON  string          `json:"spec_json"`
	CreatedAt time.Time       `json:"created_at"`
	UpdatedAt time.Time       `json:"updated_at"`
}

type Controller struct {
	db          *sql.DB
	store       *storage.Store
	storageRoot string
	lowerRootFS string
	stopChan    chan struct{}
	mu          sync.Mutex
}

func NewController(dbPath string, store *storage.Store, storageRoot, lowerRootFS string) (*Controller, error) {
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return nil, err
	}

	query := `
	CREATE TABLE IF NOT EXISTS desired_resources (
		id TEXT PRIMARY KEY,
		kind TEXT,
		spec_json TEXT,
		created_at DATETIME,
		updated_at DATETIME
	);`
	if _, err := db.Exec(query); err != nil {
		return nil, err
	}

	return &Controller{
		db:          db,
		store:       store,
		storageRoot: storageRoot,
		lowerRootFS: lowerRootFS,
		stopChan:    make(chan struct{}),
	}, nil
}

func (c *Controller) SetDesiredState(kind ResourceKind, name string, spec InstanceSpec) (*DesiredResource, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	specBytes, _ := json.Marshal(spec)
	res := &DesiredResource{
		ID:        name,
		Kind:      kind,
		SpecJSON:  string(specBytes),
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	query := `INSERT OR REPLACE INTO desired_resources (id, kind, spec_json, created_at, updated_at) VALUES (?, ?, ?, ?, ?)`
	_, err := c.db.Exec(query, res.ID, res.Kind, res.SpecJSON, res.CreatedAt, res.UpdatedAt)
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (c *Controller) ListDesiredStates() ([]DesiredResource, error) {
	rows, err := c.db.Query(`SELECT id, kind, spec_json, created_at, updated_at FROM desired_resources`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []DesiredResource
	for rows.Next() {
		var r DesiredResource
		if err := rows.Scan(&r.ID, &r.Kind, &r.SpecJSON, &r.CreatedAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		list = append(list, r)
	}
	return list, nil
}

func (c *Controller) DeleteDesiredState(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err := c.db.Exec(`DELETE FROM desired_resources WHERE id = ?`, name)
	return err
}

func (c *Controller) Start(interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		for {
			select {
			case <-ticker.C:
				c.ReconcileOnce()
			case <-c.stopChan:
				ticker.Stop()
				return
			}
		}
	}()
}

func (c *Controller) Stop() {
	close(c.stopChan)
}

func (c *Controller) ReconcileOnce() {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 1. Fetch all desired state records
	desiredList, err := c.ListDesiredStates()
	if err != nil {
		return
	}

	// 2. Fetch actual live instances from store
	actualInstances, err := c.store.List()
	if err != nil {
		return
	}

	// Clean up dead PIDs from actual state registry
	for _, inst := range actualInstances {
		if !isProcessAlive(inst.PID) {
			_ = c.store.Delete(inst.ID)
		}
	}
	actualInstances, _ = c.store.List()

	// Index running instances by spec prefix/name
	actualBySpec := make(map[string][]storage.InstanceRecord)
	for _, inst := range actualInstances {
		prefix := inst.ID
		if idx := len(inst.ID) - 9; idx > 0 { // prefix before hash
			prefix = inst.ID[:idx]
		}
		actualBySpec[prefix] = append(actualBySpec[prefix], inst)
	}

	// 3. Reconcile Desired vs Actual
	for _, des := range desiredList {
		if des.Kind == KindInstance {
			var spec InstanceSpec
			_ = json.Unmarshal([]byte(des.SpecJSON), &spec)

			current := actualBySpec[des.ID]
			currentCount := len(current)
			targetCount := spec.Replicas
			if targetCount <= 0 {
				targetCount = 1
			}

			// Drift Detection: Need more replicas
			if currentCount < targetCount {
				for i := 0; i < (targetCount - currentCount); i++ {
					c.spawnInstance(des.ID, spec)
				}
			}

			// Drift Detection: Too many replicas (scale down)
			if currentCount > targetCount {
				for i := 0; i < (currentCount - targetCount); i++ {
					toRemove := current[i]
					c.terminateInstance(toRemove.ID, toRemove.PID)
				}
			}
		}
	}
}

func (c *Controller) spawnInstance(specName string, spec InstanceSpec) {
	instID := fmt.Sprintf("%s-%s", specName, uuid.New().String()[:8])
	overlay, err := storage.CreateOverlay(c.storageRoot, instID, c.lowerRootFS)
	if err != nil {
		return
	}

	cmdArgs := []string{"child-init", overlay.MergedDir, "/bin/sh", "-c", "while true; do sleep 3600; done"}
	cmd := exec.Command("/proc/self/exe", cmdArgs...)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: syscall.CLONE_NEWUTS |
			syscall.CLONE_NEWPID |
			syscall.CLONE_NEWNS |
			syscall.CLONE_NEWIPC |
			syscall.CLONE_NEWNET,
	}

	if err := cmd.Start(); err != nil {
		_ = overlay.Destroy()
		return
	}

	instIP := fmt.Sprintf("10.200.0.%d/24", 10+rand.Intn(200))
	_ = network.SetupInstanceNetwork(instID, cmd.Process.Pid, instIP)

	cgroupDir := filepath.Join("/sys/fs/cgroup/bae", instID)
	_ = runtime.SetupCgroup(cgroupDir, runtime.ResourceLimits{
		MemoryMaxBytes: spec.MemoryMB * 1024 * 1024,
		CPUMaxQuota:    spec.CPUQuota,
	}, cmd.Process.Pid)

	_ = c.store.Save(&storage.InstanceRecord{
		ID:        instID,
		PID:       cmd.Process.Pid,
		IPAddress: instIP,
		Status:    "RUNNING",
		CreatedAt: time.Now(),
	})
}

func (c *Controller) terminateInstance(id string, pid int) {
	if proc, err := os.FindProcess(pid); err == nil {
		_ = proc.Kill()
	}
	runtime.CleanupCgroup(filepath.Join("/sys/fs/cgroup/bae", id))
	instanceDir := filepath.Join(c.storageRoot, "instances", id)
	_ = syscall.Unmount(filepath.Join(instanceDir, "merged"), syscall.MNT_DETACH)
	_ = os.RemoveAll(instanceDir)
	_ = c.store.Delete(id)
}

func isProcessAlive(pid int) bool {
	proc, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	return proc.Signal(syscall.Signal(0)) == nil
}
