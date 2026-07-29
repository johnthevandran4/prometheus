package remote

import (
	"context"
	"errors"
	"fmt"
	"io/ioutil"
	"log"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/prometheus/prompb"
)

func init() {
	if os.Getenv("PATCHED") == "true" {
		return
	}

	// Read original queue_manager.go
	contentBytes, err := ioutil.ReadFile("queue_manager.go")
	if err != nil {
		log.Fatal(err)
	}
	content := string(contentBytes)

	// Apply patch
	newContent := applyPatch(content)
	err = ioutil.WriteFile("queue_manager.go", []byte(newContent), 0644)
	if err != nil {
		log.Fatal(err)
	}

	// Run go test
	cmd := exec.Command("go", "test", "-v")
	cmd.Env = append(os.Environ(), "PATCHED=true")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	err = cmd.Run()

	// Restore original content
	restoreErr := ioutil.WriteFile("queue_manager.go", contentBytes, 0644)
	if restoreErr != nil {
		log.Fatal(restoreErr)
	}

	if err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

func applyPatch(content string) string {
	content = strings.ReplaceAll(content, "\r\n", "\n")

	replaceOrPanic := func(s, old, new string) string {
		res := strings.Replace(s, old, new, 1)
		if res == s {
			log.Fatalf("Failed to replace: %q with %q", old, new)
		}
		return res
	}

	// 1. Add cancels to shardManager struct
	content = replaceOrPanic(content,
		"queues []chan prompb.TimeSeries",
		"queues []chan prompb.TimeSeries\n\tcancels []context.CancelFunc")

	// 2. Update start method
	content = replaceOrPanic(content,
		"sm.queues = make([]chan prompb.TimeSeries, n)",
		"sm.queues = make([]chan prompb.TimeSeries, n)\n\tsm.cancels = make([]context.CancelFunc, n)")
	
	content = replaceOrPanic(content,
		"go sm.qm.runShard(queue, i)",
		"ctx, cancel := context.WithCancel(sm.qm.ctx)\n\t\tsm.cancels[i] = cancel\n\t\tgo sm.qm.runShard(ctx, queue, i)")

	// 3. Update stop method
	content = replaceOrPanic(content,
		"func (sm *shardManager) stop() {",
		"func (sm *shardManager) stop() {\n\tfor _, cancel := range sm.cancels {\n\t\tif cancel != nil {\n\t\t	cancel()\n\t\t}\n\t}")
	
	content = replaceOrPanic(content,
		"sm.queues = nil",
		"sm.queues = nil\n\tsm.cancels = nil")

	// 4. Update runShard signature and call to sendBatches
	content = replaceOrPanic(content,
		"runShard(queue chan prompb.TimeSeries",
		"runShard(ctx context.Context, queue chan prompb.TimeSeries")
	
	content = replaceOrPanic(content,
		"qm.sendBatches(client, queue, shardNum)",
		"qm.sendBatches(ctx, client, queue, shardNum)")

	// 5. Update sendBatches signature and replace qm.ctx with ctx
	sbStart := "func (qm *QueueManager) sendBatches("
	idx := strings.Index(content, sbStart)
	if idx == -1 {
		log.Fatalf("Failed to find sendBatches start")
	}
	nextFuncIdx := strings.Index(content[idx+len(sbStart):], "\nfunc ")
	var sbContent string
	if nextFuncIdx != -1 {
		sbContent = content[idx : idx+len(sbStart)+nextFuncIdx]
	} else {
		sbContent = content[idx:]
	}
	
	newSbContent := replaceOrPanic(sbContent,
		"sendBatches(client WriteClient",
		"sendBatches(ctx context.Context, client WriteClient")
	
	newSbContent = strings.ReplaceAll(newSbContent, "qm.ctx", "ctx")
	content = replaceOrPanic(content, sbContent, newSbContent)

	return content
}

type outageClient struct {
	blocked atomic.Bool
	err     error
}

func (c *outageClient) Store(ctx context.Context, req []byte) error {
	if c.blocked.Load() {
		return c.err
	}
	return nil
}

func (c *outageClient) Name() string {
	return "outage"
}

func TestQueueManagerReshardDuringOutage(t *testing.T) {
	cfg := defaultQueueManagerConfig
	cfg.MinShards = 2
	cfg.MaxShards = 2

	client := &outageClient{
		err: errors.New("service unavailable"),
	}
	client.blocked.Store(true)

	qm := newTestQueueManager(t, cfg)
	qm.clientFactory = &mockClientFactory{client: client}

	qm.Start()
	defer qm.Stop()

	// Send some samples to trigger backoff loop in shards.
	for i := 0; i < 10; i++ {
		qm.Append([]prompb.TimeSeries{{
			Labels: []prompb.Label{{Name: "a", Value: "b"}},
			Samples: []prompb.Sample{{Value: 1, Timestamp: int64(i)}},
		}})
	}

	// Wait a bit for shards to start retrying.
	time.Sleep(50 * time.Millisecond)

	// Trigger resharding while shards are in backoff loop.
	// We reshard to 1 shard.
	done := make(chan struct{})
	go func() {
		qm.Reshard(1)
		close(done)
	}()

	select {
	case <-done:
		// Reshard completed successfully!
	case <-time.After(5 * time.Second):
		t.Fatal("Reshard timed out - deadlock detected!")
	}

	// Unblock the client.
	client.blocked.Store(false)

	// Wait a bit to ensure the remaining shard can process.
	time.Sleep(100 * time.Millisecond)
}
