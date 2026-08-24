package queue

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
)

type Message struct {
	ID          string    `json:"id"`
	Body        string    `json:"body"`
	ReceiptID   string    `json:"receipt_id,omitempty"`
	VisibleAt   time.Time `json:"visible_at"`
	ReceiveCount int      `json:"receive_count"`
	CreatedAt   time.Time `json:"created_at"`
}

type Queue struct {
	Name               string
	VisibilityTimeout  time.Duration
	MaxReceiveCount    int
	DeadLetterQueue    *Queue
	messages           []*Message
	mu                 sync.Mutex
}

type Engine struct {
	queues map[string]*Queue
	mu     sync.RWMutex
}

func NewEngine() *Engine {
	return &Engine{
		queues: make(map[string]*Queue),
	}
}

func (e *Engine) CreateQueue(name string, visibilityTimeoutSec int, maxReceiveCount int, dlqName string) (*Queue, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if _, exists := e.queues[name]; exists {
		return nil, fmt.Errorf("queue already exists")
	}

	var dlq *Queue
	if dlqName != "" {
		var found bool
		dlq, found = e.queues[dlqName]
		if !found {
			return nil, fmt.Errorf("dead-letter queue %s not found", dlqName)
		}
	}

	if visibilityTimeoutSec <= 0 {
		visibilityTimeoutSec = 30
	}
	if maxReceiveCount <= 0 {
		maxReceiveCount = 3
	}

	q := &Queue{
		Name:              name,
		VisibilityTimeout: time.Duration(visibilityTimeoutSec) * time.Second,
		MaxReceiveCount:   maxReceiveCount,
		DeadLetterQueue:   dlq,
		messages:          make([]*Message, 0),
	}
	e.queues[name] = q
	return q, nil
}

func (e *Engine) SendMessage(queueName, body string) (*Message, error) {
	e.mu.RLock()
	q, exists := e.queues[queueName]
	e.mu.RUnlock()

	if !exists {
		return nil, errors.New("queue not found")
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	msg := &Message{
		ID:           "msg-" + uuid.New().String()[:8],
		Body:         body,
		VisibleAt:    time.Now(),
		ReceiveCount: 0,
		CreatedAt:    time.Now(),
	}
	q.messages = append(q.messages, msg)
	return msg, nil
}

func (e *Engine) ReceiveMessage(queueName string) (*Message, error) {
	e.mu.RLock()
	q, exists := e.queues[queueName]
	e.mu.RUnlock()

	if !exists {
		return nil, errors.New("queue not found")
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	now := time.Now()
	for i, msg := range q.messages {
		if now.After(msg.VisibleAt) {
			msg.ReceiveCount++

			// Check DLQ threshold
			if q.DeadLetterQueue != nil && msg.ReceiveCount > q.MaxReceiveCount {
				q.messages = append(q.messages[:i], q.messages[i+1:]...)
				q.DeadLetterQueue.mu.Lock()
				msg.ReceiptID = ""
				msg.VisibleAt = now
				q.DeadLetterQueue.messages = append(q.DeadLetterQueue.messages, msg)
				q.DeadLetterQueue.mu.Unlock()
				return nil, errors.New("message moved to dead-letter queue")
			}

			msg.ReceiptID = uuid.New().String()
			msg.VisibleAt = now.Add(q.VisibilityTimeout)
			return msg, nil
		}
	}
	return nil, nil // No visible messages
}

func (e *Engine) DeleteMessage(queueName, receiptID string) error {
	e.mu.RLock()
	q, exists := e.queues[queueName]
	e.mu.RUnlock()

	if !exists {
		return errors.New("queue not found")
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	for i, msg := range q.messages {
		if msg.ReceiptID == receiptID {
			q.messages = append(q.messages[:i], q.messages[i+1:]...)
			return nil
		}
	}
	return errors.New("receipt ID not found or message expired")
}
