package network

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

type Backend struct {
	URL          *url.URL
	Alive        bool
	ReverseProxy *httputil.ReverseProxy
	mu           sync.RWMutex
}

func (b *Backend) SetAlive(alive bool) {
	b.mu.Lock()
	b.Alive = alive
	b.mu.Unlock()
}

func (b *Backend) IsAlive() bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.Alive
}

type LoadBalancer struct {
	Port     int
	Backends []*Backend
	current  uint64
	server   *http.Server
	mu       sync.RWMutex
}

func NewLoadBalancer(port int) *LoadBalancer {
	return &LoadBalancer{
		Port:     port,
		Backends: make([]*Backend, 0),
	}
}

func (lb *LoadBalancer) AddBackend(rawURL string) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		return err
	}

	proxy := httputil.NewSingleHostReverseProxy(u)
	backend := &Backend{
		URL:          u,
		Alive:        true,
		ReverseProxy: proxy,
	}

	lb.mu.Lock()
	lb.Backends = append(lb.Backends, backend)
	lb.mu.Unlock()
	return nil
}

func (lb *LoadBalancer) NextBackend() *Backend {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	if len(lb.Backends) == 0 {
		return nil
	}

	// Round-robin over healthy nodes
	for i := 0; i < len(lb.Backends); i++ {
		idx := int(atomic.AddUint64(&lb.current, 1)-1) % len(lb.Backends)
		if lb.Backends[idx].IsAlive() {
			return lb.Backends[idx]
		}
	}
	return nil
}

func (lb *LoadBalancer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	peer := lb.NextBackend()
	if peer != nil {
		peer.ReverseProxy.ServeHTTP(w, r)
		return
	}
	http.Error(w, "Service Unavailable: all backends unhealthy", http.StatusServiceUnavailable)
}

func (lb *LoadBalancer) StartHealthCheck(interval time.Duration) {
	go func() {
		t := time.NewTicker(interval)
		for range t.C {
			lb.mu.RLock()
			for _, b := range lb.Backends {
				alive := isHostAlive(b.URL.Host)
				b.SetAlive(alive)
			}
			lb.mu.RUnlock()
		}
	}()
}

func isHostAlive(host string) bool {
	timeout := 1 * time.Second
	conn, err := net.DialTimeout("tcp", host, timeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func (lb *LoadBalancer) ListenAndServe() error {
	lb.StartHealthCheck(2 * time.Second)
	lb.server = &http.Server{
		Addr:    fmt.Sprintf(":%d", lb.Port),
		Handler: lb,
	}
	return lb.server.ListenAndServe()
}
