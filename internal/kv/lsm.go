package kv

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Entry struct {
	Key       string
	Value     string
	Deleted   bool
	Timestamp int64
}

type LSMStore struct {
	dir         string
	memtable    map[string]Entry
	memCapacity int
	walFile     *os.File
	sstables    []string
	mu          sync.RWMutex
}

func OpenLSM(dir string, memCapacity int) (*LSMStore, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	if memCapacity <= 0 {
		memCapacity = 100
	}

	store := &LSMStore{
		dir:         dir,
		memtable:    make(map[string]Entry),
		memCapacity: memCapacity,
		sstables:    make([]string, 0),
	}

	// Discover existing SSTables
	files, err := os.ReadDir(dir)
	if err == nil {
		for _, f := range files {
			if strings.HasPrefix(f.Name(), "sstable-") && strings.HasSuffix(f.Name(), ".db") {
				store.sstables = append(store.sstables, filepath.Join(dir, f.Name()))
			}
		}
	}
	sort.Strings(store.sstables)

	// Open or recover WAL
	walPath := filepath.Join(dir, "wal.log")
	walFile, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	store.walFile = walFile

	// Replay WAL into MemTable
	scanner := bufio.NewScanner(walFile)
	for scanner.Scan() {
		line := scanner.Text()
		parts := strings.SplitN(line, "\t", 4)
		if len(parts) == 4 {
			del, _ := strconv.ParseBool(parts[2])
			ts, _ := strconv.ParseInt(parts[3], 10, 64)
			store.memtable[parts[0]] = Entry{
				Key:       parts[0],
				Value:     parts[1],
				Deleted:   del,
				Timestamp: ts,
			}
		}
	}

	return store, nil
}

func (s *LSMStore) Put(key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry := Entry{
		Key:       key,
		Value:     value,
		Deleted:   false,
		Timestamp: time.Now().UnixNano(),
	}

	// 1. Write to WAL
	walLine := fmt.Sprintf("%s\t%s\t%t\t%d\n", entry.Key, entry.Value, entry.Deleted, entry.Timestamp)
	if _, err := s.walFile.WriteString(walLine); err != nil {
		return err
	}
	_ = s.walFile.Sync()

	// 2. Put into MemTable
	s.memtable[key] = entry

	// 3. Flush if MemTable exceeds capacity
	if len(s.memtable) >= s.memCapacity {
		if err := s.flushMemTable(); err != nil {
			return err
		}
	}
	return nil
}

func (s *LSMStore) Get(key string) (string, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// 1. Check MemTable
	if entry, exists := s.memtable[key]; exists {
		if entry.Deleted {
			return "", false, nil
		}
		return entry.Value, true, nil
	}

	// 2. Search SSTables in reverse chronological order (newest first)
	for i := len(s.sstables) - 1; i >= 0; i-- {
		entry, found, err := s.searchSSTable(s.sstables[i], key)
		if err != nil {
			return "", false, err
		}
		if found {
			if entry.Deleted {
				return "", false, nil
			}
			return entry.Value, true, nil
		}
	}

	return "", false, nil
}

func (s *LSMStore) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry := Entry{
		Key:       key,
		Value:     "",
		Deleted:   true,
		Timestamp: time.Now().UnixNano(),
	}

	walLine := fmt.Sprintf("%s\t%s\t%t\t%d\n", entry.Key, entry.Value, entry.Deleted, entry.Timestamp)
	if _, err := s.walFile.WriteString(walLine); err != nil {
		return err
	}
	_ = s.walFile.Sync()

	s.memtable[key] = entry
	return nil
}

func (s *LSMStore) flushMemTable() error {
	sstablePath := filepath.Join(s.dir, fmt.Sprintf("sstable-%016d.db", time.Now().UnixNano()))
	f, err := os.Create(sstablePath)
	if err != nil {
		return err
	}
	defer f.Close()

	keys := make([]string, 0, len(s.memtable))
	for k := range s.memtable {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		entry := s.memtable[k]
		kBytes := []byte(entry.Key)
		vBytes := []byte(entry.Value)

		_ = binary.Write(f, binary.LittleEndian, uint32(len(kBytes)))
		_ = binary.Write(f, binary.LittleEndian, uint32(len(vBytes)))
		_ = binary.Write(f, binary.LittleEndian, entry.Deleted)
		_ = binary.Write(f, binary.LittleEndian, entry.Timestamp)
		_, _ = f.Write(kBytes)
		_, _ = f.Write(vBytes)
	}

	s.sstables = append(s.sstables, sstablePath)
	s.memtable = make(map[string]Entry)

	// Reset WAL
	_ = s.walFile.Close()
	walPath := filepath.Join(s.dir, "wal.log")
	_ = os.Truncate(walPath, 0)
	var walErr error
	s.walFile, walErr = os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	return walErr
}

func (s *LSMStore) searchSSTable(sstablePath, searchKey string) (*Entry, bool, error) {
	data, err := os.ReadFile(sstablePath)
	if err != nil {
		return nil, false, err
	}

	reader := bytes.NewReader(data)
	for reader.Len() > 0 {
		var kLen, vLen uint32
		var deleted bool
		var timestamp int64

		if err := binary.Read(reader, binary.LittleEndian, &kLen); err != nil {
			if err == io.EOF {
				break
			}
			return nil, false, err
		}
		_ = binary.Read(reader, binary.LittleEndian, &vLen)
		_ = binary.Read(reader, binary.LittleEndian, &deleted)
		_ = binary.Read(reader, binary.LittleEndian, &timestamp)

		kBytes := make([]byte, kLen)
		vBytes := make([]byte, vLen)
		_, _ = io.ReadFull(reader, kBytes)
		_, _ = io.ReadFull(reader, vBytes)

		if string(kBytes) == searchKey {
			return &Entry{
				Key:       string(kBytes),
				Value:     string(vBytes),
				Deleted:   deleted,
				Timestamp: timestamp,
			}, true, nil
		}
	}
	return nil, false, nil
}

func (s *LSMStore) ForceFlush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushMemTable()
}
