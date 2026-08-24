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

	"github.com/mouli/bae/internal/functions"
	"github.com/mouli/bae/internal/metrics"
	"github.com/mouli/bae/internal/queue"
	"github.com/mouli/bae/internal/storage"
	"gopkg.in/yaml.v3"
)

const baseEndpoint = "http://localhost:8080/v1"

type StackSpec struct {
	Name      string `yaml:"name"`
	Resources struct {
		Buckets []string `yaml:"buckets"`
		Queues  []struct {
			Name              string `yaml:"name"`
			VisibilityTimeout int    `yaml:"visibility_timeout"`
			MaxRetries        int    `yaml:"max_retries"`
			DeadLetterQueue   string `yaml:"dead_letter_queue"`
		} `yaml:"queues"`
		Instances []struct {
			Name     string `yaml:"name"`
			MemoryMB int64  `yaml:"memory_mb"`
			CPUQuota int64  `yaml:"cpu_quota"`
		} `yaml:"instances"`
		Functions []struct {
			Name       string `yaml:"name"`
			Code       string `yaml:"code"`
			MemoryMB   int64  `yaml:"memory_mb"`
			TimeoutSec int    `yaml:"timeout_sec"`
		} `yaml:"functions"`
	} `yaml:"resources"`
}

func getToken() string {
	if token := os.Getenv("BAE_AUTH_TOKEN"); token != "" {
		return token
	}
	return "bae-admin-secret"
}

func sendRequest(req *http.Request) (*http.Response, error) {
	req.Header.Set("Authorization", "Bearer "+getToken())
	return http.DefaultClient.Do(req)
}

func main() {
	if len(os.Args) < 2 {
		printUsage()
		return
	}

	switch os.Args[1] {
	case "apply":
		if len(os.Args) < 3 {
			fmt.Println("Usage: baectl apply -f <stack.yaml>")
			return
		}
		filePath := os.Args[2]
		if os.Args[2] == "-f" && len(os.Args) >= 4 {
			filePath = os.Args[3]
		}
		applyStack(filePath)
	case "create":
		createInstance(64, 50000)
	case "ls":
		listInstances()
	case "rm":
		if len(os.Args) < 3 {
			fmt.Println("Usage: baectl rm <instance-id>")
			return
		}
		deleteInstance(os.Args[2])
	case "mb":
		if len(os.Args) < 3 {
			fmt.Println("Usage: baectl mb <bucket-name>")
			return
		}
		makeBucket(os.Args[2])
	case "cp":
		if len(os.Args) < 4 {
			fmt.Println("Usage: baectl cp <local-file> s3://<bucket>/<key>")
			return
		}
		copyObject(os.Args[2], os.Args[3])
	case "cat":
		if len(os.Args) < 3 {
			fmt.Println("Usage: baectl cat s3://<bucket>/<key>")
			return
		}
		catObject(os.Args[2])
	case "queue-create":
		if len(os.Args) < 3 {
			fmt.Println("Usage: baectl queue-create <name> [dlq-name]")
			return
		}
		dlq := ""
		if len(os.Args) >= 4 {
			dlq = os.Args[3]
		}
		createQueue(os.Args[2], 10, 2, dlq)
	case "queue-send":
		if len(os.Args) < 4 {
			fmt.Println("Usage: baectl queue-send <queue-name> <message-body>")
			return
		}
		sendQueueMessage(os.Args[2], os.Args[3])
	case "queue-recv":
		if len(os.Args) < 3 {
			fmt.Println("Usage: baectl queue-recv <queue-name>")
			return
		}
		recvQueueMessage(os.Args[2])
	case "queue-ack":
		if len(os.Args) < 4 {
			fmt.Println("Usage: baectl queue-ack <queue-name> <receipt-id>")
			return
		}
		ackQueueMessage(os.Args[2], os.Args[3])
	case "fn-deploy":
		if len(os.Args) < 4 {
			fmt.Println("Usage: baectl fn-deploy <fn-name> <script-file>")
			return
		}
		code, err := os.ReadFile(os.Args[3])
		if err != nil {
			fmt.Printf("File error: %v\n", err)
			return
		}
		deployFunctionRaw(os.Args[2], string(code), 32, 3)
	case "fn-invoke":
		if len(os.Args) < 3 {
			fmt.Println("Usage: baectl fn-invoke <fn-name> [payload-string]")
			return
		}
		payload := ""
		if len(os.Args) >= 4 {
			payload = os.Args[3]
		}
		invokeFunction(os.Args[2], payload)
	case "kv-put":
		if len(os.Args) < 4 {
			fmt.Println("Usage: baectl kv-put <key> <value>")
			return
		}
		putKV(os.Args[2], os.Args[3])
	case "kv-get":
		if len(os.Args) < 3 {
			fmt.Println("Usage: baectl kv-get <key>")
			return
		}
		getKV(os.Args[2])
	case "kv-del":
		if len(os.Args) < 3 {
			fmt.Println("Usage: baectl kv-del <key>")
			return
		}
		delKV(os.Args[2])
	case "elb-register":
		if len(os.Args) < 3 {
			fmt.Println("Usage: baectl elb-register <http://host:port>")
			return
		}
		registerELB(os.Args[2])
	case "metrics":
		if len(os.Args) < 3 {
			fmt.Println("Usage: baectl metrics <instance-id>")
			return
		}
		showMetrics(os.Args[2])
	default:
		printUsage()
	}
}

func printUsage() {
	fmt.Println("Usage: baectl [apply -f <stack.yaml> | create | ls | rm | mb | cp | cat | queue-create | queue-send | queue-recv | queue-ack | fn-deploy | fn-invoke | kv-put | kv-get | kv-del | elb-register | metrics <id>]")
}

func applyStack(filePath string) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		fmt.Printf("Failed to read manifest file: %v\n", err)
		return
	}

	var stack StackSpec
	if err := yaml.Unmarshal(data, &stack); err != nil {
		fmt.Printf("Failed to parse YAML manifest: %v\n", err)
		return
	}

	fmt.Printf("[bae-iac] Deploying Stack: %s\n", stack.Name)
	fmt.Println("========================================")

	// 1. Provision S3 Buckets
	for _, b := range stack.Resources.Buckets {
		makeBucket(b)
	}

	// 2. Provision SQS Queues
	for _, q := range stack.Resources.Queues {
		createQueue(q.Name, q.VisibilityTimeout, q.MaxRetries, q.DeadLetterQueue)
	}

	// 3. Provision Serverless Functions
	for _, fn := range stack.Resources.Functions {
		deployFunctionRaw(fn.Name, fn.Code, fn.MemoryMB, fn.TimeoutSec)
	}

	// 4. Provision Compute Instances
	for _, inst := range stack.Resources.Instances {
		fmt.Printf("[Compute] Spawning instance profile '%s'...\n", inst.Name)
		createInstance(inst.MemoryMB, inst.CPUQuota)
	}

	fmt.Println("========================================")
	fmt.Printf("[bae-iac] Stack '%s' provisioned successfully.\n", stack.Name)
}

func createInstance(memMB, cpuQuota int64) {
	if memMB <= 0 {
		memMB = 64
	}
	if cpuQuota <= 0 {
		cpuQuota = 50000
	}
	body := []byte(fmt.Sprintf(`{"memory_mb": %d, "cpu_quota": %d}`, memMB, cpuQuota))
	req, _ := http.NewRequest(http.MethodPost, baseEndpoint+"/instances", bytes.NewBuffer(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()

	var record storage.InstanceRecord
	_ = json.NewDecoder(resp.Body).Decode(&record)
	fmt.Printf("Created instance: %s (IP: %s, PID: %d)\n", record.ID, record.IPAddress, record.PID)
}

func listInstances() {
	req, _ := http.NewRequest(http.MethodGet, baseEndpoint+"/instances", nil)
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()

	var instances []storage.InstanceRecord
	_ = json.NewDecoder(resp.Body).Decode(&instances)

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "INSTANCE ID\tPID\tIP ADDRESS\tSTATUS\tCREATED")
	for _, inst := range instances {
		fmt.Fprintf(w, "%s\t%d\t%s\t%s\t%s\n", inst.ID, inst.PID, inst.IPAddress, inst.Status, inst.CreatedAt.Format("15:04:05"))
	}
	w.Flush()
}

func deleteInstance(id string) {
	req, _ := http.NewRequest(http.MethodDelete, baseEndpoint+"/instances/"+id, nil)
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()
	fmt.Printf("Instance %s removed.\n", id)
}

func makeBucket(bucket string) {
	req, _ := http.NewRequest(http.MethodPut, baseEndpoint+"/s3/"+bucket, nil)
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()
	fmt.Printf("[S3] Bucket '%s' created/ensured.\n", bucket)
}

func copyObject(localFile, s3URI string) {
	uri := strings.TrimPrefix(s3URI, "s3://")
	f, err := os.Open(localFile)
	if err != nil {
		fmt.Printf("File error: %v\n", err)
		return
	}
	defer f.Close()

	req, _ := http.NewRequest(http.MethodPut, baseEndpoint+"/s3/"+uri, f)
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Upload error: %v\n", err)
		return
	}
	defer resp.Body.Close()
	fmt.Printf("Uploaded %s to %s (ETag: %s)\n", localFile, s3URI, resp.Header.Get("ETag"))
}

func catObject(s3URI string) {
	uri := strings.TrimPrefix(s3URI, "s3://")
	req, _ := http.NewRequest(http.MethodGet, baseEndpoint+"/s3/"+uri, nil)
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Download error: %v\n", err)
		return
	}
	defer resp.Body.Close()
	_, _ = io.Copy(os.Stdout, resp.Body)
	fmt.Println()
}

func createQueue(name string, timeout, retries int, dlq string) {
	if timeout <= 0 {
		timeout = 10
	}
	if retries <= 0 {
		retries = 3
	}
	body, _ := json.Marshal(map[string]interface{}{
		"name":                   name,
		"visibility_timeout_sec": timeout,
		"max_receive_count":      retries,
		"dead_letter_queue":      dlq,
	})
	req, _ := http.NewRequest(http.MethodPost, baseEndpoint+"/queues", bytes.NewBuffer(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()
	fmt.Printf("[SQS] Queue '%s' created/ensured (Timeout: %ds, MaxRetries: %d).\n", name, timeout, retries)
}

func sendQueueMessage(queueName, bodyStr string) {
	b, _ := json.Marshal(map[string]string{"body": bodyStr})
	req, _ := http.NewRequest(http.MethodPost, baseEndpoint+"/queues/"+queueName+"/messages", bytes.NewBuffer(b))
	req.Header.Set("Content-Type", "application/json")
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()

	var msg queue.Message
	_ = json.NewDecoder(resp.Body).Decode(&msg)
	fmt.Printf("Sent message: ID=%s\n", msg.ID)
}

func recvQueueMessage(queueName string) {
	req, _ := http.NewRequest(http.MethodGet, baseEndpoint+"/queues/"+queueName+"/messages", nil)
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNoContent {
		fmt.Println("No messages available.")
		return
	}

	var msg queue.Message
	_ = json.NewDecoder(resp.Body).Decode(&msg)
	fmt.Printf("Received Message: ID=%s Body=%s (Receipt: %s)\n", msg.ID, msg.Body, msg.ReceiptID)
}

func ackQueueMessage(queueName, receiptID string) {
	req, _ := http.NewRequest(http.MethodDelete, baseEndpoint+"/queues/"+queueName+"/messages?receipt_id="+receiptID, nil)
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()
	fmt.Println("Message acknowledged.")
}

func deployFunctionRaw(name, code string, memMB int64, timeoutSec int) {
	if memMB <= 0 {
		memMB = 32
	}
	if timeoutSec <= 0 {
		timeoutSec = 3
	}
	body, _ := json.Marshal(map[string]interface{}{
		"name":        name,
		"code":        code,
		"memory_mb":   memMB,
		"timeout_sec": timeoutSec,
	})

	req, _ := http.NewRequest(http.MethodPost, baseEndpoint+"/functions", bytes.NewBuffer(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()
	fmt.Printf("[Lambda] Function '%s' deployed.\n", name)
}

func invokeFunction(name, payload string) {
	req, _ := http.NewRequest(http.MethodPost, baseEndpoint+"/functions/"+name, bytes.NewBufferString(payload))
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()

	var res functions.ExecutionResult
	_ = json.NewDecoder(resp.Body).Decode(&res)

	fmt.Printf("Execution ID: %s (Duration: %v, ExitCode: %d)\n", res.ExecutionID, res.Duration, res.StatusCode)
	if res.Stdout != "" {
		fmt.Printf("[STDOUT]\n%s", res.Stdout)
	}
	if res.Stderr != "" {
		fmt.Printf("[STDERR]\n%s", res.Stderr)
	}
	if res.Error != "" {
		fmt.Printf("[ERROR] %s\n", res.Error)
	}
}

func putKV(key, val string) {
	req, _ := http.NewRequest(http.MethodPut, baseEndpoint+"/dynamo/"+key, bytes.NewBufferString(val))
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()
	fmt.Printf("PUT %s => %s (OK)\n", key, val)
}

func getKV(key string) {
	req, _ := http.NewRequest(http.MethodGet, baseEndpoint+"/dynamo/"+key, nil)
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		fmt.Printf("%s => %s\n", key, string(b))
	} else {
		fmt.Printf("Key '%s' not found.\n", key)
	}
}

func delKV(key string) {
	req, _ := http.NewRequest(http.MethodDelete, baseEndpoint+"/dynamo/"+key, nil)
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()
	fmt.Printf("Deleted key '%s'\n", key)
}

func registerELB(targetURL string) {
	body, _ := json.Marshal(map[string]string{"target_url": targetURL})
	req, _ := http.NewRequest(http.MethodPost, baseEndpoint+"/elb/targets", bytes.NewBuffer(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()
	fmt.Printf("Registered target %s with Mini-ELB.\n", targetURL)
}

func showMetrics(instanceID string) {
	req, _ := http.NewRequest(http.MethodGet, baseEndpoint+"/metrics/"+instanceID, nil)
	resp, err := sendRequest(req)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer resp.Body.Close()

	var points []metrics.MetricPoint
	_ = json.NewDecoder(resp.Body).Decode(&points)

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "TIMESTAMP\tMEMORY (BYTES)\tCPU (USEC)")
	for _, p := range points {
		fmt.Fprintf(w, "%s\t%d\t%d\n", p.Timestamp.Format("15:04:05"), p.MemoryUsed, p.CPUUsageUS)
	}
	w.Flush()
}
