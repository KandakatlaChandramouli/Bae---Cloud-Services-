package iam

import (
	"context"
	"net/http"
	"strings"
	"sync"
)

type Action string

const (
	ActionComputeCreate Action = "compute:CreateInstance"
	ActionComputeList   Action = "compute:ListInstances"
	ActionComputeDelete Action = "compute:DeleteInstance"
	ActionS3Put         Action = "s3:PutObject"
	ActionS3Get         Action = "s3:GetObject"
	ActionS3Delete      Action = "s3:DeleteObject"
	ActionS3CreateBucket Action = "s3:CreateBucket"
)

type Policy struct {
	AllowedActions []Action
}

type Manager struct {
	mu     sync.RWMutex
	tokens map[string]Policy
}

func NewManager() *Manager {
	m := &Manager{
		tokens: make(map[string]Policy),
	}
	// Root/Admin token with full access
	m.tokens["bae-admin-secret"] = Policy{
		AllowedActions: []Action{
			ActionComputeCreate,
			ActionComputeList,
			ActionComputeDelete,
			ActionS3Put,
			ActionS3Get,
			ActionS3Delete,
			ActionS3CreateBucket,
		},
	}
	// Read-only token
	m.tokens["bae-readonly-secret"] = Policy{
		AllowedActions: []Action{
			ActionComputeList,
			ActionS3Get,
		},
	}
	return m
}

func (m *Manager) IsAuthorized(token string, action Action) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()

	policy, exists := m.tokens[token]
	if !exists {
		return false
	}

	for _, a := range policy.AllowedActions {
		if a == action {
			return true
		}
	}
	return false
}

type contextKey string

const UserTokenKey contextKey = "userToken"

func (m *Manager) Middleware(next http.HandlerFunc, requiredAction Action) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		authHeader := r.Header.Get("Authorization")
		token := strings.TrimPrefix(authHeader, "Bearer ")

		if token == "" || !m.IsAuthorized(token, requiredAction) {
			http.Error(w, `{"error": "Unauthorized: missing token or forbidden action"}`, http.StatusForbidden)
			return
		}

		ctx := context.WithValue(r.Context(), UserTokenKey, token)
		next(w, r.WithContext(ctx))
	}
}
