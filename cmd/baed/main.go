package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/mouli/bae/internal/functions"
	"github.com/mouli/bae/internal/iam"
	"github.com/mouli/bae/internal/kv"
	"github.com/mouli/bae/internal/metrics"
	"github.com/mouli/bae/internal/network"
	"github.com/mouli/bae/internal/queue"
	"github.com/mouli/bae/internal/runtime"
	"github.com/mouli/bae/internal/storage"
)

var (
	store          *storage.Store
	s3Engine       *storage.S3Engine
	iamManager     *iam.Manager
	queueEngine    *queue.Engine
	functionEngine *functions.Engine
	kvStore        *kv.LSMStore
	loadBalancer   *network.LoadBalancer
	metricsEngine  *metrics.Collector
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "child-init" {
		child()
		return
	}

	if err := network.EnsureBridge(); err != nil {
		fmt.Printf("Bridge warning: %v\n", err)
	}

	_ = os.MkdirAll("data", 0755)
	var err error
	store, err = storage.NewStore("data/bae.db")
	if err != nil {
		fmt.Printf("Database failure: %v\n", err)
		os.Exit(1)
	}

	s3Engine, err = storage.NewS3Engine("data/s3")
	if err != nil {
		fmt.Printf("S3 failure: %v\n", err)
		os.Exit(1)
	}

	kvStore, err = kv.OpenLSM("data/dynamo", 5)
	if err != nil {
		fmt.Printf("KV Store failure: %v\n", err)
		os.Exit(1)
	}

	lowerRootFS, _ := filepath.Abs("assets/rootfs/alpine")
	storageRoot, _ := filepath.Abs("data/storage")
	functionEngine = functions.NewEngine(storageRoot, lowerRootFS)

	queueEngine = queue.NewEngine()
	iamManager = iam.NewManager()
	metricsEngine = metrics.NewCollector()

	// Periodic CloudWatch metrics collector loop (every 3s)
	go func() {
		ticker := time.NewTicker(3 * time.Second)
		for range ticker.C {
			instances, err := store.List()
			if err == nil {
				for _, inst := range instances {
					if inst.Status == "RUNNING" {
						_, _ = metricsEngine.Record(inst.ID)
					}
				}
			}
		}
	}()

	// Initialize Mini-ELB on port 9000
	loadBalancer = network.NewLoadBalancer(9000)
	go func() {
		if err := loadBalancer.ListenAndServe(); err != nil {
			fmt.Printf("LB failure: %v\n", err)
		}
	}()

	http.HandleFunc("/v1/instances", handleInstances)
	http.HandleFunc("/v1/instances/", handleInstanceOperations)
	http.HandleFunc("/v1/s3/", handleS3)
	http.HandleFunc("/v1/queues", handleCreateQueue)
	http.HandleFunc("/v1/queues/", handleQueueOperations)
	http.HandleFunc("/v1/functions", handleRegisterFunction)
	http.HandleFunc("/v1/functions/", handleInvokeFunction)
	http.HandleFunc("/v1/dynamo/", handleDynamo)
	http.HandleFunc("/v1/elb/targets", handleELBTargets)
	http.HandleFunc("/v1/metrics/", handleMetrics)

	fmt.Println("bae-control-plane listening on :8080 | Mini-ELB listening on :9000")
	if err := http.ListenAndServe("0.0.0.0:8080", nil); err != nil {
		fmt.Printf("Server failure: %v\n", err)
	}
}

type CreateInstanceRequest struct {
	MemoryMB int64 `json:"memory_mb"`
	CPUQuota int64 `json:"cpu_quota"`
}

func handleInstances(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")

	switch r.Method {
	case http.MethodGet:
		if !iamManager.IsAuthorized(token, iam.ActionComputeList) {
			http.Error(w, `{"error": "Forbidden"}`, http.StatusForbidden)
			return
		}
		instances, err := store.List()
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		json.NewEncoder(w).Encode(instances)

	case http.MethodPost:
		if !iamManager.IsAuthorized(token, iam.ActionComputeCreate) {
			http.Error(w, `{"error": "Forbidden"}`, http.StatusForbidden)
			return
		}
		var req CreateInstanceRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.MemoryMB == 0 {
			req.MemoryMB = 64
		}
		if req.CPUQuota == 0 {
			req.CPUQuota = 50000
		}

		instID := "i-" + uuid.New().String()[:8]
		lowerRootFS, _ := filepath.Abs("assets/rootfs/alpine")
		storageRoot, _ := filepath.Abs("data/storage")

		overlay, err := storage.CreateOverlay(storageRoot, instID, lowerRootFS)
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
		_ = network.SetupInstanceNetwork(instID, cmd.Process.Pid, instIP)

		cgroupDir := filepath.Join("/sys/fs/cgroup/bae", instID)
		_ = runtime.SetupCgroup(cgroupDir, runtime.ResourceLimits{
			MemoryMaxBytes: req.MemoryMB * 1024 * 1024,
			CPUMaxQuota:    req.CPUQuota,
		}, cmd.Process.Pid)

		record := &storage.InstanceRecord{
			ID:        instID,
			PID:       cmd.Process.Pid,
			IPAddress: instIP,
			Status:    "RUNNING",
			CreatedAt: time.Now(),
		}
		_ = store.Save(record)

		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(record)
	}
}

func handleInstanceOperations(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !iamManager.IsAuthorized(token, iam.ActionComputeDelete) {
		http.Error(w, `{"error": "Forbidden"}`, http.StatusForbidden)
		return
	}

	id := filepath.Base(r.URL.Path)
	if r.Method != http.MethodDelete {
		http.Error(w, "Method not allowed", 405)
		return
	}

	record, err := store.Get(id)
	if err != nil {
		http.Error(w, "Instance not found", 404)
		return
	}

	if proc, err := os.FindProcess(record.PID); err == nil {
		_ = proc.Kill()
	}

	runtime.CleanupCgroup(filepath.Join("/sys/fs/cgroup/bae", id))

	storageRoot, _ := filepath.Abs("data/storage")
	instanceDir := filepath.Join(storageRoot, "instances", id)
	_ = syscall.Unmount(filepath.Join(instanceDir, "merged"), syscall.MNT_DETACH)
	_ = os.RemoveAll(instanceDir)

	_ = store.Delete(id)
	w.WriteHeader(http.StatusNoContent)
}

func handleS3(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/s3/"), "/")
	bucket := parts[0]

	if len(parts) == 1 {
		if r.Method == http.MethodPut {
			if !iamManager.IsAuthorized(token, iam.ActionS3CreateBucket) {
				http.Error(w, `{"error": "Forbidden"}`, http.StatusForbidden)
				return
			}
			if err := s3Engine.CreateBucket(bucket); err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
			w.WriteHeader(http.StatusCreated)
			return
		}
		http.Error(w, "Method not allowed", 405)
		return
	}

	key := strings.Join(parts[1:], "/")
	switch r.Method {
	case http.MethodPut:
		if !iamManager.IsAuthorized(token, iam.ActionS3Put) {
			http.Error(w, `{"error": "Forbidden"}`, http.StatusForbidden)
			return
		}
		etag, err := s3Engine.PutObject(bucket, key, r.Body)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		if !iamManager.IsAuthorized(token, iam.ActionS3Get) {
			http.Error(w, `{"error": "Forbidden"}`, http.StatusForbidden)
			return
		}
		f, err := s3Engine.GetObject(bucket, key)
		if err != nil {
			http.Error(w, "Object not found", 404)
			return
		}
		defer f.Close()
		_, _ = io.Copy(w, f)

	case http.MethodDelete:
		if !iamManager.IsAuthorized(token, iam.ActionS3Delete) {
			http.Error(w, `{"error": "Forbidden"}`, http.StatusForbidden)
			return
		}
		if err := s3Engine.DeleteObject(bucket, key); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

type CreateQueueRequest struct {
	Name                 string `json:"name"`
	VisibilityTimeoutSec int    `json:"visibility_timeout_sec"`
	MaxReceiveCount      int    `json:"max_receive_count"`
	DeadLetterQueue      string `json:"dead_letter_queue"`
}

func handleCreateQueue(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", 405)
		return
	}
	var req CreateQueueRequest
	_ = json.NewDecoder(r.Body).Decode(&req)

	_, err := queueEngine.CreateQueue(req.Name, req.VisibilityTimeoutSec, req.MaxReceiveCount, req.DeadLetterQueue)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	w.WriteHeader(http.StatusCreated)
}

func handleQueueOperations(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/queues/"), "/")
	qName := parts[0]

	if len(parts) >= 2 && parts[1] == "messages" {
		switch r.Method {
		case http.MethodPost:
			var req struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			msg, err := queueEngine.SendMessage(qName, req.Body)
			if err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			w.WriteHeader(http.StatusCreated)
			json.NewEncoder(w).Encode(msg)

		case http.MethodGet:
			msg, err := queueEngine.ReceiveMessage(qName)
			if err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			if msg == nil {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			json.NewEncoder(w).Encode(msg)

		case http.MethodDelete:
			receiptID := r.URL.Query().Get("receipt_id")
			if err := queueEngine.DeleteMessage(qName, receiptID); err != nil {
				http.Error(w, err.Error(), 400)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}
	}
}

func handleRegisterFunction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", 405)
		return
	}

	var req struct {
		Name       string `json:"name"`
		Code       string `json:"code"`
		MemoryMB   int64  `json:"memory_mb"`
		TimeoutSec int    `json:"timeout_sec"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)

	functionEngine.RegisterFunction(functions.FunctionConfig{
		Name:     req.Name,
		Code:     req.Code,
		MemoryMB: req.MemoryMB,
		Timeout:  time.Duration(req.TimeoutSec) * time.Second,
	})

	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(map[string]string{"status": "registered", "function": req.Name})
}

func handleInvokeFunction(w http.ResponseWriter, r *http.Request) {
	name := filepath.Base(r.URL.Path)
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", 405)
		return
	}

	payloadBytes, _ := io.ReadAll(r.Body)
	result, err := functionEngine.Invoke(name, string(payloadBytes))
	if err != nil {
		http.Error(w, fmt.Sprintf(`{"error": "%v"}`, err), 400)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

func handleDynamo(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/v1/dynamo/")

	switch r.Method {
	case http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		if err := kvStore.Put(key, string(body)); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		val, found, err := kvStore.Get(key)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		if !found {
			http.Error(w, "Key not found", 404)
			return
		}
		w.Write([]byte(val))

	case http.MethodDelete:
		if err := kvStore.Delete(key); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func handleELBTargets(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", 405)
		return
	}

	var req struct {
		TargetURL string `json:"target_url"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)

	if err := loadBalancer.AddBackend(req.TargetURL); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}

	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(map[string]string{"status": "target_registered", "target": req.TargetURL})
}

func handleMetrics(w http.ResponseWriter, r *http.Request) {
	instID := filepath.Base(r.URL.Path)
	pts := metricsEngine.GetMetrics(instID)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(pts)
}

func child() {
	rootfs := os.Args[2]
	targetCmd := os.Args[3:]

	_ = syscall.Sethostname([]byte("bae-instance"))
	_ = os.WriteFile(filepath.Join(rootfs, "etc/resolv.conf"), []byte("nameserver 8.8.8.8\n"), 0644)

	if err := runtime.PivotRoot(rootfs); err != nil {
		os.Exit(1)
	}

	_ = syscall.Mount("proc", "/proc", "proc", 0, "")
	cmd := exec.Command(targetCmd[0], targetCmd[1:]...)
	_ = cmd.Run()
	_ = syscall.Unmount("/proc", 0)
}
