package storage

import (
	"database/sql"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type InstanceRecord struct {
	ID        string    `json:"id"`
	PID       int       `json:"pid"`
	IPAddress string    `json:"ip_address"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

type Store struct {
	db *sql.DB
}

func NewStore(dbPath string) (*Store, error) {
	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return nil, err
	}

	query := `
	CREATE TABLE IF NOT EXISTS instances (
		id TEXT PRIMARY KEY,
		pid INTEGER,
		ip_address TEXT,
		status TEXT,
		created_at DATETIME
	);`
	if _, err := db.Exec(query); err != nil {
		return nil, err
	}

	return &Store{db: db}, nil
}

func (s *Store) Save(inst *InstanceRecord) error {
	query := `INSERT OR REPLACE INTO instances (id, pid, ip_address, status, created_at) VALUES (?, ?, ?, ?, ?)`
	_, err := s.db.Exec(query, inst.ID, inst.PID, inst.IPAddress, inst.Status, inst.CreatedAt)
	return err
}

func (s *Store) List() ([]InstanceRecord, error) {
	rows, err := s.db.Query(`SELECT id, pid, ip_address, status, created_at FROM instances`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var instances []InstanceRecord
	for rows.Next() {
		var i InstanceRecord
		if err := rows.Scan(&i.ID, &i.PID, &i.IPAddress, &i.Status, &i.CreatedAt); err != nil {
			return nil, err
		}
		instances = append(instances, i)
	}
	return instances, nil
}

func (s *Store) Get(id string) (*InstanceRecord, error) {
	var i InstanceRecord
	row := s.db.QueryRow(`SELECT id, pid, ip_address, status, created_at FROM instances WHERE id = ?`, id)
	if err := row.Scan(&i.ID, &i.PID, &i.IPAddress, &i.Status, &i.CreatedAt); err != nil {
		return nil, err
	}
	return &i, nil
}

func (s *Store) Delete(id string) error {
	_, err := s.db.Exec(`DELETE FROM instances WHERE id = ?`, id)
	return err
}
