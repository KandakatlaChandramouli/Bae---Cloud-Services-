package functions

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/mouli/bae/internal/runtime"
	"github.com/mouli/bae/internal/storage"
)

type FunctionConfig struct {
	Name       string        `json:"name"`
	Code       string        `json:"code"`       // Shell or script body
	MemoryMB   int64         `json:"memory_mb"`  // Memory limit
	Timeout    time.Duration `json:"timeout"`    // Execution timeout
	StorageDir string        `json:"-"`
	RootFS     string        `json:"-"`
}

type ExecutionResult struct {
	ExecutionID string        `json:"execution_id"`
	StatusCode  int           `json:"status_code"`
	Stdout      string        `json:"stdout"`
	Stderr      string        `json:"stderr"`
	Duration    time.Duration `json:"duration"`
	Error       string        `json:"error,omitempty"`
}

type Engine struct {
	functions  map[string]FunctionConfig
	storageDir string
	rootFS     string
}

func NewEngine(storageDir, rootFS string) *Engine {
	return &Engine{
		functions:  make(map[string]FunctionConfig),
		storageDir: storageDir,
		rootFS:     rootFS,
	}
}

func (e *Engine) RegisterFunction(cfg FunctionConfig) {
	if cfg.MemoryMB <= 0 {
		cfg.MemoryMB = 32
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	cfg.StorageDir = e.storageDir
	cfg.RootFS = e.rootFS
	e.functions[cfg.Name] = cfg
}

func (e *Engine) Invoke(name string, payload string) (*ExecutionResult, error) {
	fn, exists := e.functions[name]
	if !exists {
		return nil, fmt.Errorf("function '%s' not registered", name)
	}

	execID := "fn-exec-" + uuid.New().String()[:8]
	start := time.Now()

	// 1. Create ephemeral OverlayFS isolation
	overlay, err := storage.CreateOverlay(e.storageDir, execID, e.rootFS)
	if err != nil {
		return nil, fmt.Errorf("failed to create sandbox overlay: %w", err)
	}
	defer func() {
		_ = overlay.Destroy()
	}()

	// 2. Write executable script inside sandbox rootfs
	scriptPath := filepath.Join(overlay.MergedDir, "handler.sh")
	if err := os.WriteFile(scriptPath, []byte(fn.Code), 0755); err != nil {
		return nil, fmt.Errorf("failed to write function payload: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), fn.Timeout)
	defer cancel()

	cmdArgs := []string{"child-init", overlay.MergedDir, "/bin/sh", "/handler.sh"}
	cmd := exec.CommandContext(ctx, "/proc/self/exe", cmdArgs...)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: syscall.CLONE_NEWUTS |
			syscall.CLONE_NEWPID |
			syscall.CLONE_NEWNS |
			syscall.CLONE_NEWIPC,
	}

	cmd.Stdin = bytes.NewBufferString(payload)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("failed to start sandbox: %w", err)
	}

	// 3. Apply Cgroups v2 resource throttle
	cgroupDir := filepath.Join("/sys/fs/cgroup/bae", execID)
	_ = runtime.SetupCgroup(cgroupDir, runtime.ResourceLimits{
		MemoryMaxBytes: fn.MemoryMB * 1024 * 1024,
		CPUMaxQuota:    25000, // 25% CPU throttle
	}, cmd.Process.Pid)
	defer runtime.CleanupCgroup(cgroupDir)

	runErr := cmd.Wait()
	duration := time.Since(start)

	res := &ExecutionResult{
		ExecutionID: execID,
		Stdout:      stdout.String(),
		Stderr:      stderr.String(),
		Duration:    duration,
		StatusCode:  0,
	}

	if runErr != nil {
		if ctx.Err() == context.DeadlineExceeded {
			res.StatusCode = 124
			res.Error = "execution timed out"
		} else if exitErr, ok := runErr.(*exec.ExitError); ok {
			res.StatusCode = exitErr.ExitCode()
			res.Error = runErr.Error()
		} else {
			res.StatusCode = 1
			res.Error = runErr.Error()
		}
	}

	return res, nil
}
