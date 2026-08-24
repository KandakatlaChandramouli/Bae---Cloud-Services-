package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/mouli/bae/internal/functions"
	"github.com/mouli/bae/internal/storage"
)

const baseEndpoint = "http://localhost:8080/v1"
const token = "bae-admin-secret"

func sendReq(method, path string, body []byte) (*http.Response, error) {
	req, err := http.NewRequest(method, baseEndpoint+path, bytes.NewBuffer(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return http.DefaultClient.Do(req)
}

type BenchResult struct {
	Name    string
	Samples int
	P50     time.Duration
	P95     time.Duration
	P99     time.Duration
	Min     time.Duration
	Max     time.Duration
}

func calcStats(name string, latencies []time.Duration) BenchResult {
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	n := len(latencies)
	return BenchResult{
		Name:    name,
		Samples: n,
		Min:     latencies[0],
		Max:     latencies[n-1],
		P50:     latencies[n*50/100],
		P95:     latencies[n*95/100],
		P99:     latencies[n*99/100],
	}
}

func main() {
	fmt.Println("=================================================================")
	fmt.Println("         BAE INFRASTRUCTURE BENCHMARK SUITE (v0.1 BASELINE)      ")
	fmt.Println("=================================================================")

	var results []BenchResult

	// 1. S3 PUT & GET Latency
	_, _ = sendReq(http.MethodPut, "/s3/bench-bucket", nil)
	payload := []byte("benchmarking payload data stream 1024 bytes")
	
	var s3PutLatencies []time.Duration
	var s3GetLatencies []time.Duration
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("obj-%d", i)
		
		t0 := time.Now()
		_, _ = sendReq(http.MethodPut, "/s3/bench-bucket/"+key, payload)
		s3PutLatencies = append(s3PutLatencies, time.Since(t0))

		t1 := time.Now()
		resp, _ := sendReq(http.MethodGet, "/s3/bench-bucket/"+key, nil)
		if resp != nil {
			_, _ = io.ReadAll(resp.Body)
			resp.Body.Close()
		}
		s3GetLatencies = append(s3GetLatencies, time.Since(t1))
	}
	results = append(results, calcStats("S3 PUT Object", s3PutLatencies))
	results = append(results, calcStats("S3 GET Object", s3GetLatencies))

	// 2. SQS Enqueue & Dequeue Latency
	qBody, _ := json.Marshal(map[string]interface{}{"name": "bench-queue", "visibility_timeout_sec": 5})
	_, _ = sendReq(http.MethodPost, "/queues", qBody)

	var sqsSendLatencies []time.Duration
	var sqsRecvLatencies []time.Duration
	for i := 0; i < 20; i++ {
		msgBody, _ := json.Marshal(map[string]string{"body": fmt.Sprintf("task-%d", i)})
		t0 := time.Now()
		_, _ = sendReq(http.MethodPost, "/queues/bench-queue/messages", msgBody)
		sqsSendLatencies = append(sqsSendLatencies, time.Since(t0))

		t1 := time.Now()
		resp, _ := sendReq(http.MethodGet, "/queues/bench-queue/messages", nil)
		if resp != nil {
			_, _ = io.ReadAll(resp.Body)
			resp.Body.Close()
		}
		sqsRecvLatencies = append(sqsRecvLatencies, time.Since(t1))
	}
	results = append(results, calcStats("SQS Send Message", sqsSendLatencies))
	results = append(results, calcStats("SQS Receive Message", sqsRecvLatencies))

	// 3. Mini-DynamoDB LSM Put & Get Latency
	var kvPutLatencies []time.Duration
	var kvGetLatencies []time.Duration
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("bench-key-%d", i)
		t0 := time.Now()
		_, _ = sendReq(http.MethodPut, "/dynamo/"+key, []byte("bench-value"))
		kvPutLatencies = append(kvPutLatencies, time.Since(t0))

		t1 := time.Now()
		resp, _ := sendReq(http.MethodGet, "/dynamo/"+key, nil)
		if resp != nil {
			_, _ = io.ReadAll(resp.Body)
			resp.Body.Close()
		}
		kvGetLatencies = append(kvGetLatencies, time.Since(t1))
	}
	results = append(results, calcStats("DynamoDB Put (WAL/MemTable)", kvPutLatencies))
	results = append(results, calcStats("DynamoDB Get (MemTable/SST)", kvGetLatencies))

	// 4. Lambda Ephemeral Sandbox Execution Latency
	fnBody, _ := json.Marshal(map[string]interface{}{
		"name": "bench-fn",
		"code": "#!/bin/sh\nread -r x\necho $x",
	})
	_, _ = sendReq(http.MethodPost, "/functions", fnBody)

	var fnLatencies []time.Duration
	for i := 0; i < 10; i++ {
		t0 := time.Now()
		resp, _ := sendReq(http.MethodPost, "/functions/bench-fn", []byte("ping"))
		if resp != nil {
			var r functions.ExecutionResult
			_ = json.NewDecoder(resp.Body).Decode(&r)
			resp.Body.Close()
		}
		fnLatencies = append(fnLatencies, time.Since(t0))
	}
	results = append(results, calcStats("Lambda Micro-Sandbox Exec", fnLatencies))

	// 5. Compute Instance Lifecycle (Create & Destroy)
	var instCreateLatencies []time.Duration
	var instDeleteLatencies []time.Duration
	for i := 0; i < 3; i++ {
		t0 := time.Now()
		resp, _ := sendReq(http.MethodPost, "/instances", []byte(`{"memory_mb": 32, "cpu_quota": 25000}`))
		instCreateLatencies = append(instCreateLatencies, time.Since(t0))

		if resp != nil && resp.StatusCode == http.StatusCreated {
			var rec storage.InstanceRecord
			_ = json.NewDecoder(resp.Body).Decode(&rec)
			resp.Body.Close()

			t1 := time.Now()
			_, _ = sendReq(http.MethodDelete, "/instances/"+rec.ID, nil)
			instDeleteLatencies = append(instDeleteLatencies, time.Since(t1))
		}
	}
	results = append(results, calcStats("Compute Instance Create (NS+Net+Cgroup)", instCreateLatencies))
	results = append(results, calcStats("Compute Instance Destroy (Cleanup)", instDeleteLatencies))

	// Print Summary Table
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "\nBENCHMARK METRIC\tSAMPLES\tMIN\tP50\tP95\tP99\tMAX")
	fmt.Fprintln(w, strings.Repeat("-", 80))
	for _, r := range results {
		fmt.Fprintf(w, "%s\t%d\t%v\t%v\t%v\t%v\t%v\n", r.Name, r.Samples, r.Min, r.P50, r.P95, r.P99, r.Max)
	}
	w.Flush()
	fmt.Println("=================================================================")
}
