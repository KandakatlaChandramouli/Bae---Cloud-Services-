package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/mouli/bae/internal/storage"
)

type ChaosResult struct {
	ExperimentName string
	Trials         int
	SuccessRate    float64
	P50Latency     time.Duration
	P95Latency     time.Duration
	P99Latency     time.Duration
	MinLatency     time.Duration
	MaxLatency     time.Duration
}

func calcStats(name string, latencies []time.Duration, successes, total int) ChaosResult {
	if len(latencies) == 0 {
		return ChaosResult{ExperimentName: name, Trials: total}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	n := len(latencies)
	return ChaosResult{
		ExperimentName: name,
		Trials:         total,
		SuccessRate:    (float64(successes) / float64(total)) * 100.0,
		MinLatency:     latencies[0],
		MaxLatency:     latencies[n-1],
		P50Latency:     latencies[n*50/100],
		P95Latency:     latencies[n*95/100],
		P99Latency:     latencies[n*99/100],
	}
}

func main() {
	fmt.Println("=================================================================")
	fmt.Println("       BAE CHAOS INJECTION & FAULT TOLERANCE BENCHMARK (v0.6)    ")
	fmt.Println("=================================================================")

	// Cleanup prior state
	_ = exec.Command("sudo", "pkill", "-9", "-f", "baed").Run()
	_ = exec.Command("sudo", "pkill", "-9", "-f", "baestore").Run()
	time.Sleep(1 * time.Second)

	var results []ChaosResult

	// --- Experiment 1: Raft Leader Kill & Election Latency (MTTR) ---
	fmt.Println("[Chaos] Running Experiment 1: Raft Leader Kill & Failover Latency...")
	var electionLatencies []time.Duration
	raftSuccesses := 0

	for trial := 1; trial <= 5; trial++ {
		c1 := exec.Command("./bin/baed", "c1", "8080", "c1=http://127.0.0.1:8080,c2=http://127.0.0.1:8081,c3=http://127.0.0.1:8082")
		c2 := exec.Command("./bin/baed", "c2", "8081", "c1=http://127.0.0.1:8080,c2=http://127.0.0.1:8081,c3=http://127.0.0.1:8082")
		c3 := exec.Command("./bin/baed", "c3", "8082", "c1=http://127.0.0.1:8080,c2=http://127.0.0.1:8081,c3=http://127.0.0.1:8082")
		_ = c1.Start()
		_ = c2.Start()
		_ = c3.Start()

		time.Sleep(800 * time.Millisecond)

		leaderAddr, leaderCmd := getActiveLeader([]string{"http://127.0.0.1:8080", "http://127.0.0.1:8081", "http://127.0.0.1:8082"}, []*exec.Cmd{c1, c2, c3})
		if leaderAddr != "" && leaderCmd != nil {
			t0 := time.Now()
			_ = leaderCmd.Process.Signal(syscall.SIGKILL)

			survivingPeers := getSurvivingPeers([]string{"http://127.0.0.1:8080", "http://127.0.0.1:8081", "http://127.0.0.1:8082"}, leaderAddr)
			newLeaderFound := false
			for time.Since(t0) < 3*time.Second {
				for _, peer := range survivingPeers {
					role := getNodeRole(peer)
					if role == "LEADER" {
						electionLatencies = append(electionLatencies, time.Since(t0))
						raftSuccesses++
						newLeaderFound = true
						break
					}
				}
				if newLeaderFound {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
		}

		if c1.Process != nil { _ = c1.Process.Kill() }
		if c2.Process != nil { _ = c2.Process.Kill() }
		if c3.Process != nil { _ = c3.Process.Kill() }
		time.Sleep(500 * time.Millisecond)
	}
	results = append(results, calcStats("Raft Leader Failover (MTTR)", electionLatencies, raftSuccesses, 5))

	// --- Experiment 2: Distributed Storage Degraded Quorum Read/Write ---
	fmt.Println("[Chaos] Running Experiment 2: Storage Node Degradation & Quorum Availability...")
	s1 := exec.Command("./bin/baestore", "s1", "9201")
	s2 := exec.Command("./bin/baestore", "s2", "9202")
	s3 := exec.Command("./bin/baestore", "s3", "9203")
	_ = s1.Start()
	_ = s2.Start()
	_ = s3.Start()
	time.Sleep(500 * time.Millisecond)

	ring := storage.NewHashRing(64)
	ring.AddNode("s1", "http://127.0.0.1:9201")
	ring.AddNode("s2", "http://127.0.0.1:9202")
	ring.AddNode("s3", "http://127.0.0.1:9203")
	qc := storage.NewQuorumCoordinator(ring)

	// Kill one storage node (1 of 3 dead -> degraded cluster)
	_ = s1.Process.Signal(syscall.SIGKILL)

	var degradedWriteLatencies []time.Duration
	var degradedReadLatencies []time.Duration
	writeSuccesses := 0
	readSuccesses := 0

	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("chaos-key-%d", i)
		val := []byte(fmt.Sprintf("chaos-payload-content-%d", i))

		t0 := time.Now()
		err := qc.PutObject("chaos-bucket", key, val)
		if err == nil {
			degradedWriteLatencies = append(degradedWriteLatencies, time.Since(t0))
			writeSuccesses++
		}

		t1 := time.Now()
		data, err := qc.GetObject("chaos-bucket", key)
		if err == nil && len(data) > 0 {
			degradedReadLatencies = append(degradedReadLatencies, time.Since(t1))
			readSuccesses++
		}
	}

	results = append(results, calcStats("Degraded Storage Write (W=2, 1 Dead)", degradedWriteLatencies, writeSuccesses, 20))
	results = append(results, calcStats("Degraded Storage Read (R=2, 1 Dead)", degradedReadLatencies, readSuccesses, 20))

	if s2.Process != nil { _ = s2.Process.Kill() }
	if s3.Process != nil { _ = s3.Process.Kill() }

	// Print Summary Table
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "\nCHAOS EXPERIMENT\tTRIALS\tAVAILABILITY\tMIN\tP50\tP95\tP99\tMAX")
	fmt.Fprintln(w, strings.Repeat("-", 90))
	for _, r := range results {
		fmt.Fprintf(w, "%s\t%d\t%.1f%%\t%v\t%v\t%v\t%v\t%v\n",
			r.ExperimentName, r.Trials, r.SuccessRate, r.MinLatency, r.P50Latency, r.P95Latency, r.P99Latency, r.MaxLatency)
	}
	w.Flush()
	fmt.Println("=================================================================")
}

func getNodeRole(addr string) string {
	client := http.Client{Timeout: 50 * time.Millisecond}
	resp, err := client.Get(addr + "/v1/raft/status")
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	var res struct {
		Role string `json:"role"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&res)
	return res.Role
}

func getActiveLeader(addrs []string, cmds []*exec.Cmd) (string, *exec.Cmd) {
	for i, addr := range addrs {
		if getNodeRole(addr) == "LEADER" {
			return addr, cmds[i]
		}
	}
	return "", nil
}

func getSurvivingPeers(all []string, dead string) []string {
	var out []string
	for _, a := range all {
		if a != dead {
			out = append(out, a)
		}
	}
	return out
}
