package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/mouli/bae/internal/network"
	"github.com/mouli/bae/internal/runtime"
	"github.com/mouli/bae/internal/storage"
)

type WorkerAgent struct {
	NodeID      string
	ControlAddr string
	AgentPort   int
	TotalMemMB  int64
	StorageRoot string
	LowerRootFS string
	Store       *storage.Store
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "child-init" {
		child()
		return
	}

	if len(os.Args) < 4 {
		fmt.Println("Usage: baelet <node-id> <agent-port> <control-plane-url>")
		os.Exit(1)
	}

	nodeID := os.Args[1]
	agentPort, _ := strconv.Atoi(os.Args[2])
	controlAddr := os.Args[3]

	if err := network.EnsureBridge(); err != nil {
		fmt.Printf("Bridge warning: %v\n", err)
	}

	dataDir := filepath.Join("data/nodes", nodeID)
	_ = os.MkdirAll(dataDir, 0755)
	store, _ := storage.NewStore(filepath.Join(dataDir, "node.db"))
	lowerRootFS, _ := filepath.Abs("assets/rootfs/alpine")

	agent := &WorkerAgent{
		NodeID:      nodeID,
		ControlAddr: controlAddr,
		AgentPort:   agentPort,
		TotalMemMB:  1024, // 1GB pool
		StorageRoot: filepath.Join(dataDir, "storage"),
		LowerRootFS: lowerRootFS,
		Store:       store,
	}

	// Start Heartbeat Lease Loop
	go agent.startHeartbeatLoop()

	// Expose Worker Execution Endpoints
	http.HandleFunc("/v1/tasks/run", agent.handleRunTask)
	http.HandleFunc("/v1/tasks/stop", agent.handleStopTask)

	fmt.Printf("[%s] baelet worker listening on :%d\n", nodeID, agentPort)
	if err := http.ListenAndServe(fmt.Sprintf("0.0.0.0:%d", agentPort), nil); err != nil {
		fmt.Printf("Worker error: %v\n", err)
	}
}

func (a *WorkerAgent) startHeartbeatLoop() {
	ticker := time.NewTicker(2 * time.Second)
	for range ticker.C {
		instances, _ := a.Store.List()
		var usedMem int64
		for _, inst := range instances {
			if inst.Status == "RUNNING" {
				usedMem += 64 // baseline per instance
			}
		}

		payload, _ := json.Marshal(map[string]interface{}{
			"id":              a.NodeID,
			"address":         fmt.Sprintf("http://127.0.0.1:%d", a.AgentPort),
			"total_memory_mb": a.TotalMemMB,
			"used_memory_mb":  usedMem,
			"total_cpus":      2,
		})

		req, _ := http.NewRequest(http.MethodPost, a.ControlAddr+"/v1/nodes/heartbeat", bytes.NewBuffer(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer bae-admin-secret")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
		}
	}
}

func (a *WorkerAgent) handleRunTask(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", 405)
		return
	}

	var req struct {
		InstanceID string `json:"instance_id"`
		MemoryMB   int64  `json:"memory_mb"`
		CPUQuota   int64  `json:"cpu_quota"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)

	overlay, err := storage.CreateOverlay(a.StorageRoot, req.InstanceID, a.LowerRootFS)
	if err != nil {
		http.Error(w, err.Error(), 500)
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
		http.Error(w, err.Error(), 500)
		return
	}

	instIP := fmt.Sprintf("10.200.0.%d/24", 10+rand.Intn(200))
	_ = network.SetupInstanceNetwork(req.InstanceID, cmd.Process.Pid, instIP)

	cgroupDir := filepath.Join("/sys/fs/cgroup/bae", req.InstanceID)
	_ = runtime.SetupCgroup(cgroupDir, runtime.ResourceLimits{
		MemoryMaxBytes: req.MemoryMB * 1024 * 1024,
		CPUMaxQuota:    req.CPUQuota,
	}, cmd.Process.Pid)

	rec := &storage.InstanceRecord{
		ID:        req.InstanceID,
		PID:       cmd.Process.Pid,
		IPAddress: instIP,
		Status:    "RUNNING",
		CreatedAt: time.Now(),
	}
	_ = a.Store.Save(rec)

	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(rec)
}

func (a *WorkerAgent) handleStopTask(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	rec, err := a.Store.Get(id)
	if err != nil {
		http.Error(w, "Not found", 404)
		return
	}

	if proc, err := os.FindProcess(rec.PID); err == nil {
		_ = proc.Kill()
	}
	runtime.CleanupCgroup(filepath.Join("/sys/fs/cgroup/bae", id))
	instanceDir := filepath.Join(a.StorageRoot, "instances", id)
	_ = syscall.Unmount(filepath.Join(instanceDir, "merged"), syscall.MNT_DETACH)
	_ = os.RemoveAll(instanceDir)
	_ = a.Store.Delete(id)

	w.WriteHeader(http.StatusNoContent)
}

func child() {
	rootfs := os.Args[2]
	targetCmd := os.Args[3:]
	_ = syscall.Sethostname([]byte("bae-worker-node"))
	_ = os.WriteFile(filepath.Join(rootfs, "etc/resolv.conf"), []byte("nameserver 8.8.8.8\n"), 0644)
	if err := runtime.PivotRoot(rootfs); err != nil {
		os.Exit(1)
	}
	_ = syscall.Mount("proc", "/proc", "proc", 0, "")
	cmd := exec.Command(targetCmd[0], targetCmd[1:]...)
	_ = cmd.Run()
	_ = syscall.Unmount("/proc", 0)
}
