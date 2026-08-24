package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

type OverlayMount struct {
	BaseDir   string
	LowerDir  string
	UpperDir  string
	WorkDir   string
	MergedDir string
}

func CreateOverlay(storageRoot, instanceID, lowerDir string) (*OverlayMount, error) {
	instanceDir := filepath.Join(storageRoot, "instances", instanceID)
	upperDir := filepath.Join(instanceDir, "upper")
	workDir := filepath.Join(instanceDir, "work")
	mergedDir := filepath.Join(instanceDir, "merged")

	for _, dir := range []string{upperDir, workDir, mergedDir} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, fmt.Errorf("failed to create overlay directory %s: %w", dir, err)
		}
	}

	opts := fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s", lowerDir, upperDir, workDir)
	if err := syscall.Mount("overlay", mergedDir, "overlay", 0, opts); err != nil {
		return nil, fmt.Errorf("failed to mount overlayfs: %w", err)
	}

	return &OverlayMount{
		BaseDir:   instanceDir,
		LowerDir:  lowerDir,
		UpperDir:  upperDir,
		WorkDir:   workDir,
		MergedDir: mergedDir,
	}, nil
}

func (m *OverlayMount) Destroy() error {
	if err := syscall.Unmount(m.MergedDir, syscall.MNT_DETACH); err != nil {
		return fmt.Errorf("failed to unmount overlay: %w", err)
	}
	return os.RemoveAll(m.BaseDir)
}
