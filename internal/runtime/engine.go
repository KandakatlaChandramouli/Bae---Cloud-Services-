package runtime

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
)

type ResourceLimits struct {
	MemoryMaxBytes int64
	CPUMaxQuota    int64
}

func SetupCgroup(cgroupPath string, limits ResourceLimits, pid int) error {
	// Enable controllers in root cgroup if not already enabled
	_ = os.WriteFile("/sys/fs/cgroup/cgroup.subtree_control", []byte("+memory +cpu"), 0644)

	// Ensure parent base exists and has controllers enabled
	parentDir := filepath.Dir(cgroupPath)
	if err := os.MkdirAll(parentDir, 0755); err == nil {
		_ = os.WriteFile(filepath.Join(parentDir, "cgroup.subtree_control"), []byte("+memory +cpu"), 0644)
	}

	if err := os.MkdirAll(cgroupPath, 0755); err != nil {
		return fmt.Errorf("failed to create cgroup: %w", err)
	}

	if limits.MemoryMaxBytes > 0 {
		memFile := filepath.Join(cgroupPath, "memory.max")
		if err := os.WriteFile(memFile, []byte(strconv.FormatInt(limits.MemoryMaxBytes, 10)), 0644); err != nil {
			return fmt.Errorf("failed to set memory limit: %w", err)
		}
	}

	if limits.CPUMaxQuota > 0 {
		cpuFile := filepath.Join(cgroupPath, "cpu.max")
		val := fmt.Sprintf("%d 100000", limits.CPUMaxQuota)
		if err := os.WriteFile(cpuFile, []byte(val), 0644); err != nil {
			return fmt.Errorf("failed to set cpu limit: %w", err)
		}
	}

	procsFile := filepath.Join(cgroupPath, "cgroup.procs")
	return os.WriteFile(procsFile, []byte(strconv.Itoa(pid)), 0644)
}

func CleanupCgroup(cgroupPath string) {
	_ = os.Remove(cgroupPath)
}

func PivotRoot(newRoot string) error {
	putOld := filepath.Join(newRoot, ".oldroot")
	if err := os.MkdirAll(putOld, 0700); err != nil {
		return err
	}

	if err := syscall.Mount(newRoot, newRoot, "", syscall.MS_BIND|syscall.MS_REC, ""); err != nil {
		return fmt.Errorf("failed to bind mount rootfs: %w", err)
	}

	if err := syscall.PivotRoot(newRoot, putOld); err != nil {
		return fmt.Errorf("pivot_root error: %w", err)
	}

	if err := os.Chdir("/"); err != nil {
		return fmt.Errorf("chdir error: %w", err)
	}

	if err := syscall.Unmount("/.oldroot", syscall.MNT_DETACH); err != nil {
		return fmt.Errorf("unmount oldroot error: %w", err)
	}

	return os.Remove("/.oldroot")
}
