package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/mouli/bae/internal/storage"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		return
	}

	switch os.Args[1] {
	case "cluster-status":
		if len(os.Args) < 3 {
			fmt.Println("Usage: baectl cluster-status <url1,url2,url3>")
			return
		}
		checkClusterStatus(os.Args[2])
	case "propose":
		if len(os.Args) < 4 {
			fmt.Println("Usage: baectl propose <leader-url> <command-payload>")
			return
		}
		proposeCommand(os.Args[2], os.Args[3])
	case "dstore-put":
		if len(os.Args) < 5 {
			fmt.Println("Usage: baectl dstore-put <storage-peers-csv> s3://<bucket>/<key> <content>")
			return
		}
		dstorePut(os.Args[2], os.Args[3], os.Args[4])
	case "dstore-get":
		if len(os.Args) < 4 {
			fmt.Println("Usage: baectl dstore-get <storage-peers-csv> s3://<bucket>/<key>")
			return
		}
		dstoreGet(os.Args[2], os.Args[3])
	default:
		printUsage()
	}
}

func printUsage() {
	fmt.Println("Usage: baectl [cluster-status | propose | dstore-put <peers> s3://<b>/<k> <val> | dstore-get <peers> s3://<b>/<k>]")
}

func initRing(peersCSV string) *storage.QuorumCoordinator {
	ring := storage.NewHashRing(64)
	peers := strings.Split(peersCSV, ",")
	for i, p := range peers {
		nodeID := fmt.Sprintf("store-%d", i+1)
		ring.AddNode(nodeID, p)
	}
	return storage.NewQuorumCoordinator(ring)
}

func dstorePut(peersCSV, uri, content string) {
	qc := initRing(peersCSV)
	cleanURI := strings.TrimPrefix(uri, "s3://")
	parts := strings.SplitN(cleanURI, "/", 2)
	if len(parts) < 2 {
		fmt.Println("Invalid S3 URI. Format: s3://<bucket>/<key>")
		return
	}

	err := qc.PutObject(parts[0], parts[1], []byte(content))
	if err != nil {
		fmt.Printf("Quorum Write Failed: %v\n", err)
		return
	}
	fmt.Printf("[Quorum W=%d/N=%d] Replicated '%s' successfully across storage partitions.\n", qc.WriteQuorum, qc.Replicas, uri)
}

func dstoreGet(peersCSV, uri string) {
	qc := initRing(peersCSV)
	cleanURI := strings.TrimPrefix(uri, "s3://")
	parts := strings.SplitN(cleanURI, "/", 2)
	if len(parts) < 2 {
		fmt.Println("Invalid S3 URI. Format: s3://<bucket>/<key>")
		return
	}

	data, err := qc.GetObject(parts[0], parts[1])
	if err != nil {
		fmt.Printf("Quorum Read Failed: %v\n", err)
		return
	}
	fmt.Printf("[Quorum R=%d/N=%d] Payload: %s\n", qc.ReadQuorum, qc.Replicas, string(data))
}

func checkClusterStatus(endpoints string) {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "ENDPOINT\tNODE ID\tTERM\tROLE")

	for _, ep := range bytes.Split([]byte(endpoints), []byte(",")) {
		resp, err := http.Get(string(ep) + "/v1/raft/status")
		if err != nil {
			fmt.Fprintf(w, "%s\tUNREACHABLE\t-\t-\n", ep)
			continue
		}
		var status struct {
			NodeID string `json:"node_id"`
			Term   int    `json:"term"`
			Role   string `json:"role"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&status)
		resp.Body.Close()

		fmt.Fprintf(w, "%s\t%s\t%d\t%s\n", ep, status.NodeID, status.Term, status.Role)
	}
	w.Flush()
}

func proposeCommand(leaderURL, cmd string) {
	body, _ := json.Marshal(map[string]string{"command": cmd})
	resp, err := http.Post(leaderURL+"/v1/cluster/propose", "application/json", bytes.NewBuffer(body))
	if err != nil {
		fmt.Printf("Propose error: %v\n", err)
		return
	}
	defer resp.Body.Close()

	b, _ := io.ReadAll(resp.Body)
	fmt.Printf("Response (%d): %s\n", resp.StatusCode, string(b))
}
