package franzgoe2e

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type brokerProc struct {
	bin     string
	dataDir string
	addr    string
	port    int
	cmd     *exec.Cmd
	logs    bytes.Buffer
}

func resolveNomakBin(t *testing.T) string {
	t.Helper()
	if envBin := os.Getenv("NOMAK_BIN"); envBin != "" {
		abs, err := filepath.Abs(envBin)
		if err != nil {
			t.Fatalf("resolve NOMAK_BIN: %v", err)
		}
		if _, err := os.Stat(abs); err != nil {
			t.Fatalf("NOMAK_BIN %q not found: %v", abs, err)
		}
		return abs
	}

	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	candidate := filepath.Join(repoRoot, "nomak")
	if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
		return candidate
	}

	// Build a temporary binary with blood if none exists at repo root.
	bloodBin := os.Getenv("BLOOD_BIN")
	if bloodBin == "" {
		if p, err := exec.LookPath("blood"); err == nil {
			bloodBin = p
		} else if home, err := os.UserHomeDir(); err == nil {
			p := filepath.Join(home, ".blood", "bin", "blood")
			if _, err := os.Stat(p); err == nil {
				bloodBin = p
			}
		}
	}
	if bloodBin == "" {
		t.Fatalf("nomak binary not found at %s and `blood` not found on PATH; run `blood build nomak.main -o ./nomak` first", candidate)
	}

	outBin := filepath.Join(t.TempDir(), "nomak")
	buildCmd := exec.Command(bloodBin, "build", "nomak.main", "-o", outBin)
	buildCmd.Dir = repoRoot
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("blood build failed: %v\n%s", err, string(out))
	}
	return outBin
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func startBroker(t *testing.T, bin, dataDir string) *brokerProc {
	t.Helper()
	port := freePort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	bp := &brokerProc{
		bin:     bin,
		dataDir: dataDir,
		addr:    addr,
		port:    port,
	}
	bp.cmd = exec.Command(
		bin,
		"serve",
		"--listen", addr,
		"--advertised-host", "127.0.0.1",
		"--advertised-port", strconv.Itoa(port),
		"--broker-id", "1",
		"--cluster-id", "nomak-franz-e2e",
		"--data-dir", dataDir,
		"--no-auto-create-topics",
	)
	bp.cmd.Stdout = &bp.logs
	bp.cmd.Stderr = &bp.logs
	if err := bp.cmd.Start(); err != nil {
		t.Fatalf("start nomak: %v", err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return bp
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = bp.cmd.Process.Kill()
	_, _ = bp.cmd.Process.Wait()
	t.Fatalf("nomak failed to listen on %s within 10s; logs:\n%s", addr, bp.logs.String())
	return nil
}

func (bp *brokerProc) stop(t *testing.T) {
	t.Helper()
	if bp == nil || bp.cmd == nil || bp.cmd.Process == nil {
		return
	}
	if bp.cmd.ProcessState != nil && bp.cmd.ProcessState.Exited() {
		return
	}
	_ = bp.cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() {
		done <- bp.cmd.Wait()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("nomak exited with error on SIGTERM: %v\nlogs:\n%s", err, bp.logs.String())
		}
	case <-time.After(5 * time.Second):
		_ = bp.cmd.Process.Kill()
		<-done
		t.Fatalf("nomak did not exit cleanly within 5s after SIGTERM\nlogs:\n%s", bp.logs.String())
	}
}

func newAdmin(t *testing.T, addr string) (*kgo.Client, *kadm.Client) {
	t.Helper()
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(addr),
		kgo.ClientID("nomak-franz-admin"),
	)
	if err != nil {
		t.Fatalf("new admin client: %v", err)
	}
	return cl, kadm.NewClient(cl)
}

func createTopic(t *testing.T, ctx context.Context, adm *kadm.Client, name string, partitions int32, configs map[string]*string) {
	t.Helper()
	resp, err := adm.CreateTopics(ctx, partitions, 1, configs, name)
	if err != nil {
		t.Fatalf("CreateTopics(%s): %v", name, err)
	}
	res, ok := resp[name]
	if !ok {
		t.Fatalf("CreateTopics(%s): missing response entry", name)
	}
	if res.Err != nil {
		t.Fatalf("CreateTopics(%s) error: %v", name, res.Err)
	}
}

func strPtr(s string) *string { return &s }

func TestAdminAPIs(t *testing.T) {
	bin := resolveNomakBin(t)
	bp := startBroker(t, bin, t.TempDir())
	defer bp.stop(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cl, adm := newAdmin(t, bp.addr)
	defer cl.Close()

	// 1. ApiVersions & Metadata / BrokerMetadata
	avReq := kmsg.NewPtrApiVersionsRequest()
	avReq.ClientSoftwareName = "franz-go"
	avReq.ClientSoftwareVersion = "1.22.4"
	avResp, err := avReq.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("ApiVersions: %v", err)
	}
	if avResp.ErrorCode != 0 {
		t.Fatalf("ApiVersions error code: %d", avResp.ErrorCode)
	}
	apiKeys := make(map[int16]bool, len(avResp.ApiKeys))
	for _, k := range avResp.ApiKeys {
		apiKeys[k.ApiKey] = true
	}
	for _, key := range []int16{0, 1, 2, 3, 8, 9, 10, 11, 12, 13, 14, 15, 16, 18, 19, 20, 22, 32, 33, 37, 42, 44, 47, 60} {
		if !apiKeys[key] {
			t.Fatalf("ApiVersions missing expected API key %d", key)
		}
	}

	bmeta, err := adm.BrokerMetadata(ctx)
	if err != nil {
		t.Fatalf("BrokerMetadata: %v", err)
	}
	if bmeta.Controller != 1 || len(bmeta.Brokers) != 1 || bmeta.Brokers[0].NodeID != 1 {
		t.Fatalf("unexpected broker metadata: %+v", bmeta)
	}

	// 2. CreateTopics with config
	topic := "franz-admin-topic"
	createTopic(t, ctx, adm, topic, 3, map[string]*string{
		"retention.ms": strPtr("86400000"),
	})

	// 3. ListTopics
	topics, err := adm.ListTopics(ctx, topic)
	if err != nil {
		t.Fatalf("ListTopics: %v", err)
	}
	td, ok := topics[topic]
	if !ok || td.Err != nil {
		t.Fatalf("topic %s missing or errored: %+v", topic, td)
	}
	if len(td.Partitions) != 3 {
		t.Fatalf("expected 3 partitions, got %d", len(td.Partitions))
	}
	var zeroID [16]byte
	if td.ID == zeroID {
		t.Fatalf("expected non-zero topic UUID")
	}

	// 4. DescribeTopicConfigs & IncrementalAlterTopicConfigs
	tcfgs, err := adm.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		t.Fatalf("DescribeTopicConfigs: %v", err)
	}
	rc, err := tcfgs.On(topic, nil)
	if err != nil {
		t.Fatalf("DescribeTopicConfigs.On: %v", err)
	}
	foundRet := false
	for _, c := range rc.Configs {
		if c.Key == "retention.ms" && c.Value != nil && *c.Value == "86400000" {
			foundRet = true
		}
	}
	if !foundRet {
		t.Fatalf("expected retention.ms=86400000 in topic configs, got %+v", rc.Configs)
	}

	alterRes, err := adm.AlterTopicConfigs(ctx, []kadm.AlterConfig{
		{Op: kadm.SetConfig, Name: "max.message.bytes", Value: strPtr("2097152")},
		{Op: kadm.DeleteConfig, Name: "retention.ms"},
	}, topic)
	if err != nil {
		t.Fatalf("AlterTopicConfigs: %v", err)
	}
	if _, err := alterRes.On(topic, nil); err != nil {
		t.Fatalf("AlterTopicConfigs response error: %v", err)
	}

	tcfgs2, err := adm.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		t.Fatalf("DescribeTopicConfigs after alter: %v", err)
	}
	rc2, err := tcfgs2.On(topic, nil)
	if err != nil {
		t.Fatalf("DescribeTopicConfigs2.On: %v", err)
	}
	cfgMap := make(map[string]string)
	for _, c := range rc2.Configs {
		if c.Value != nil {
			cfgMap[c.Key] = *c.Value
		}
	}
	if cfgMap["max.message.bytes"] != "2097152" {
		t.Fatalf("expected max.message.bytes=2097152, got %q", cfgMap["max.message.bytes"])
	}
	if cfgMap["retention.ms"] == "86400000" {
		t.Fatalf("expected retention.ms override deleted, still %q", cfgMap["retention.ms"])
	}

	// 5. DescribeBrokerConfigs
	bcfgs, err := adm.DescribeBrokerConfigs(ctx, 1)
	if err != nil {
		t.Fatalf("DescribeBrokerConfigs: %v", err)
	}
	brc, err := bcfgs.On("1", nil)
	if err != nil {
		t.Fatalf("DescribeBrokerConfigs.On(1): %v", err)
	}
	brokerIDVal := ""
	for _, c := range brc.Configs {
		if c.Key == "broker.id" && c.Value != nil {
			brokerIDVal = *c.Value
		}
	}
	if brokerIDVal != "1" {
		t.Fatalf("expected broker.id=1 in broker configs, got %q", brokerIDVal)
	}

	// 5b. AlterBrokerConfigs (set & delete)
	alterBrokerRes, err := adm.AlterBrokerConfigs(ctx, []kadm.AlterConfig{
		{Op: kadm.SetConfig, Name: "log.segment.bytes", Value: strPtr("33554432")},
	}, 1)
	if err != nil {
		t.Fatalf("AlterBrokerConfigs set: %v", err)
	}
	if _, err := alterBrokerRes.On("1", nil); err != nil {
		t.Fatalf("AlterBrokerConfigs set response error: %v", err)
	}
	bcfgs2, err := adm.DescribeBrokerConfigs(ctx, 1)
	if err != nil {
		t.Fatalf("DescribeBrokerConfigs after alter: %v", err)
	}
	brc2, err := bcfgs2.On("1", nil)
	if err != nil {
		t.Fatalf("DescribeBrokerConfigs2.On(1): %v", err)
	}
	segBytes := ""
	for _, c := range brc2.Configs {
		if c.Key == "log.segment.bytes" && c.Value != nil {
			segBytes = *c.Value
		}
	}
	if segBytes != "33554432" {
		t.Fatalf("expected log.segment.bytes=33554432, got %q", segBytes)
	}
	delBrokerRes, err := adm.AlterBrokerConfigs(ctx, []kadm.AlterConfig{
		{Op: kadm.DeleteConfig, Name: "log.segment.bytes"},
	}, 1)
	if err != nil {
		t.Fatalf("AlterBrokerConfigs delete: %v", err)
	}
	if _, err := delBrokerRes.On("1", nil); err != nil {
		t.Fatalf("AlterBrokerConfigs delete response error: %v", err)
	}

	// 5c. DescribeCluster & InitProducerId monotonic allocation + KIP-360 epoch bump
	dcReq := kmsg.NewPtrDescribeClusterRequest()
	dcResp, err := dcReq.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("DescribeCluster: %v", err)
	}
	if dcResp.ErrorCode != 0 || dcResp.ClusterID != "nomak-franz-e2e" || dcResp.ControllerID != 1 || len(dcResp.Brokers) != 1 {
		t.Fatalf("unexpected DescribeCluster response: %+v", dcResp)
	}

	ipReq1 := kmsg.NewPtrInitProducerIDRequest()
	ipReq1.TransactionTimeoutMillis = 15000
	ipResp1, err := ipReq1.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("InitProducerId #1: %v", err)
	}
	if ipResp1.ErrorCode != 0 || ipResp1.ProducerID < 1 || ipResp1.ProducerEpoch != 0 {
		t.Fatalf("unexpected InitProducerId #1: %+v", ipResp1)
	}
	ipReq2 := kmsg.NewPtrInitProducerIDRequest()
	ipReq2.TransactionTimeoutMillis = 15000
	ipReq2.ProducerID = ipResp1.ProducerID
	ipReq2.ProducerEpoch = ipResp1.ProducerEpoch
	ipResp2, err := ipReq2.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("InitProducerId #2 (epoch bump): %v", err)
	}
	if ipResp2.ErrorCode != 0 || ipResp2.ProducerID != ipResp1.ProducerID || ipResp2.ProducerEpoch != 1 {
		t.Fatalf("expected KIP-360 epoch bump to 1 for pid %d, got %+v", ipResp1.ProducerID, ipResp2)
	}

	// 6. CreatePartitions (3 -> 5)
	upRes, err := adm.UpdatePartitions(ctx, 5, topic)
	if err != nil {
		t.Fatalf("UpdatePartitions: %v", err)
	}
	if err := upRes.Error(); err != nil {
		t.Fatalf("UpdatePartitions response error: %v", err)
	}
	topics2, err := adm.ListTopics(ctx, topic)
	if err != nil {
		t.Fatalf("ListTopics after expand: %v", err)
	}
	if len(topics2[topic].Partitions) != 5 {
		t.Fatalf("expected 5 partitions after expand, got %d", len(topics2[topic].Partitions))
	}

	// 7. DeleteTopics
	delRes, err := adm.DeleteTopics(ctx, topic)
	if err != nil {
		t.Fatalf("DeleteTopics: %v", err)
	}
	if err := delRes.Error(); err != nil {
		t.Fatalf("DeleteTopics response error: %v", err)
	}
	allTopics, err := adm.ListTopics(ctx)
	if err != nil {
		t.Fatalf("ListTopics after delete: %v", err)
	}
	if _, exists := allTopics[topic]; exists {
		t.Fatalf("topic %s still listed after delete", topic)
	}
}

func TestIdempotentProducerAndCompressedPassthrough(t *testing.T) {
	bin := resolveNomakBin(t)
	bp := startBroker(t, bin, t.TempDir())
	defer bp.stop(t)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	adminCl, adm := newAdmin(t, bp.addr)
	defer adminCl.Close()

	codecs := []struct {
		name  string
		codec kgo.CompressionCodec
	}{
		{"none", kgo.NoCompression()},
		{"gzip", kgo.GzipCompression()},
		{"snappy", kgo.SnappyCompression()},
		{"lz4", kgo.Lz4Compression()},
		{"zstd", kgo.ZstdCompression()},
	}

	for _, tc := range codecs {
		t.Run(tc.name, func(t *testing.T) {
			topic := "franz-codec-" + tc.name
			createTopic(t, ctx, adm, topic, 3, nil)

			// Default franz-go producer uses idempotence (InitProducerId + acks=all).
			prod, err := kgo.NewClient(
				kgo.SeedBrokers(bp.addr),
				kgo.ClientID("franz-prod-"+tc.name),
				kgo.ProducerBatchCompression(tc.codec),
				kgo.ProducerLinger(10*time.Millisecond),
			)
			if err != nil {
				t.Fatalf("new producer (%s): %v", tc.name, err)
			}
			defer prod.Close()

			const n = 40
			expected := make(map[string]string, n)
			recs := make([]*kgo.Record, 0, n)
			for i := 0; i < n; i++ {
				k := fmt.Sprintf("key-%s-%02d", tc.name, i)
				v := fmt.Sprintf("val-%s-%03d-%s", tc.name, i, strings.Repeat("x", 64))
				expected[k] = v
				recs = append(recs, &kgo.Record{
					Topic: topic,
					Key:   []byte(k),
					Value: []byte(v),
					Headers: []kgo.RecordHeader{
						{Key: "codec", Value: []byte(tc.name)},
						{Key: "seq", Value: []byte(strconv.Itoa(i))},
					},
				})
			}

			results := prod.ProduceSync(ctx, recs...)
			if err := results.FirstErr(); err != nil {
				t.Fatalf("ProduceSync (%s): %v", tc.name, err)
			}

			cons, err := kgo.NewClient(
				kgo.SeedBrokers(bp.addr),
				kgo.ClientID("franz-cons-"+tc.name),
				kgo.ConsumeTopics(topic),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			)
			if err != nil {
				t.Fatalf("new consumer (%s): %v", tc.name, err)
			}
			defer cons.Close()

			got := make(map[string]string, n)
			partitionsSeen := make(map[int32]bool)
			for len(got) < n {
				fetches := cons.PollFetches(ctx)
				if errs := fetches.Errors(); len(errs) > 0 {
					t.Fatalf("PollFetches (%s) errors: %+v", tc.name, errs)
				}
				fetches.EachRecord(func(r *kgo.Record) {
					k := string(r.Key)
					got[k] = string(r.Value)
					partitionsSeen[r.Partition] = true
					if len(r.Headers) != 2 || r.Headers[0].Key != "codec" || string(r.Headers[0].Value) != tc.name {
						t.Errorf("unexpected headers on record %s: %+v", k, r.Headers)
					}
				})
			}

			if len(got) != len(expected) {
				t.Fatalf("codec %s: expected %d records, got %d", tc.name, len(expected), len(got))
			}
			for k, wantV := range expected {
				if gotV, ok := got[k]; !ok || gotV != wantV {
					t.Fatalf("codec %s: record %q mismatch: got=%q want=%q", tc.name, k, gotV, wantV)
				}
			}
			if len(partitionsSeen) < 2 {
				t.Fatalf("codec %s: expected records spread across multiple partitions, saw %v", tc.name, partitionsSeen)
			}
		})
	}
}

func consumeExact(t *testing.T, ctx context.Context, cl *kgo.Client, want int) []*kgo.Record {
	t.Helper()
	var out []*kgo.Record
	for len(out) < want {
		fetches := cl.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			t.Fatalf("PollFetches errors: %+v", errs)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			out = append(out, r)
		})
	}
	return out
}

func TestConsumerGroupOffsetsAndAdminLifecycle(t *testing.T) {
	bin := resolveNomakBin(t)
	bp := startBroker(t, bin, t.TempDir())
	defer bp.stop(t)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	adminCl, adm := newAdmin(t, bp.addr)
	defer adminCl.Close()

	topic := "franz-cg-topic"
	group := "franz-cg-1"
	createTopic(t, ctx, adm, topic, 3, nil)

	// Produce batch 1: 60 records
	prod, err := kgo.NewClient(
		kgo.SeedBrokers(bp.addr),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
	)
	if err != nil {
		t.Fatalf("new producer: %v", err)
	}
	defer prod.Close()

	var batch1 []*kgo.Record
	for i := 0; i < 60; i++ {
		batch1 = append(batch1, &kgo.Record{
			Topic: topic,
			Key:   []byte(fmt.Sprintf("k-%d", i)),
			Value: []byte(fmt.Sprintf("v-%03d", i)),
		})
	}
	if err := prod.ProduceSync(ctx, batch1...).FirstErr(); err != nil {
		t.Fatalf("produce batch 1: %v", err)
	}

	// Consumer 1 joins group, consumes all 60 records, commits offsets, and leaves cleanly.
	c1, err := kgo.NewClient(
		kgo.SeedBrokers(bp.addr),
		kgo.ClientID("franz-cg-c1"),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		t.Fatalf("new consumer 1: %v", err)
	}
	recs1 := consumeExact(t, ctx, c1, 60)
	if err := c1.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatalf("CommitUncommittedOffsets (c1): %v", err)
	}
	c1.Close()

	seen1 := make(map[string]bool, 60)
	for _, r := range recs1 {
		seen1[string(r.Value)] = true
	}
	if len(seen1) != 60 {
		t.Fatalf("expected 60 unique records in batch 1, got %d", len(seen1))
	}

	// Verify ListGroups, DescribeGroups, FetchOffsets, and lag == 0.
	listed, err := adm.ListGroups(ctx)
	if err != nil {
		t.Fatalf("ListGroups: %v", err)
	}
	if _, ok := listed[group]; !ok {
		t.Fatalf("expected group %q in ListGroups, got %v", group, listed.Groups())
	}

	described, err := adm.DescribeGroups(ctx, group)
	if err != nil {
		t.Fatalf("DescribeGroups: %v", err)
	}
	dg, ok := described[group]
	if !ok || dg.Err != nil {
		t.Fatalf("DescribeGroups(%s): %+v", group, dg)
	}
	if dg.State != "Empty" {
		t.Fatalf("expected Empty state after c1 left, got %q", dg.State)
	}

	committed, err := adm.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatalf("FetchOffsets: %v", err)
	}
	endOffsets, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		t.Fatalf("ListEndOffsets: %v", err)
	}
	var sumCommitted, sumEnd int64
	for p := int32(0); p < 3; p++ {
		co, ok := committed.Lookup(topic, p)
		if !ok || co.Err != nil {
			t.Fatalf("missing committed offset for p%d: %+v", p, co)
		}
		eo, ok := endOffsets.Lookup(topic, p)
		if !ok || eo.Err != nil {
			t.Fatalf("missing end offset for p%d: %+v", p, eo)
		}
		if co.At != eo.Offset {
			t.Fatalf("p%d lag mismatch: committed=%d end=%d", p, co.At, eo.Offset)
		}
		sumCommitted += co.At
		sumEnd += eo.Offset
	}
	if sumCommitted != 60 || sumEnd != 60 {
		t.Fatalf("expected sumCommitted=60 sumEnd=60, got %d / %d", sumCommitted, sumEnd)
	}

	// Produce batch 2: 15 new records; consumer 2 must resume strictly from committed offsets.
	var batch2 []*kgo.Record
	want2 := make(map[string]bool, 15)
	for i := 60; i < 75; i++ {
		v := fmt.Sprintf("v-%03d", i)
		want2[v] = true
		batch2 = append(batch2, &kgo.Record{
			Topic: topic,
			Key:   []byte(fmt.Sprintf("k-%d", i)),
			Value: []byte(v),
		})
	}
	if err := prod.ProduceSync(ctx, batch2...).FirstErr(); err != nil {
		t.Fatalf("produce batch 2: %v", err)
	}

	c2, err := kgo.NewClient(
		kgo.SeedBrokers(bp.addr),
		kgo.ClientID("franz-cg-c2"),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		t.Fatalf("new consumer 2: %v", err)
	}
	recs2 := consumeExact(t, ctx, c2, 15)
	if err := c2.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatalf("CommitUncommittedOffsets (c2): %v", err)
	}
	c2.Close()

	for _, r := range recs2 {
		v := string(r.Value)
		if !want2[v] {
			t.Fatalf("consumer 2 received unexpected/duplicate record %q", v)
		}
		delete(want2, v)
	}
	if len(want2) != 0 {
		t.Fatalf("consumer 2 missed records: %v", want2)
	}

	// DeleteOffsets for partition 0 via OffsetDelete (API 47)
	var delSet kadm.TopicsSet
	delSet.Add(topic, 0)
	odRes, err := adm.DeleteOffsets(ctx, group, delSet)
	if err != nil {
		t.Fatalf("DeleteOffsets: %v", err)
	}
	if err := odRes.Error(); err != nil {
		t.Fatalf("DeleteOffsets partition error: %v", err)
	}

	afterDel, err := adm.FetchOffsetsForTopics(ctx, group, topic)
	if err != nil {
		t.Fatalf("FetchOffsetsForTopics after DeleteOffsets: %v", err)
	}
	if co0, ok := afterDel.Lookup(topic, 0); ok && co0.At != -1 {
		t.Fatalf("expected p0 offset deleted, got %+v", co0)
	}
	if co1, ok := afterDel.Lookup(topic, 1); !ok || co1.At <= 0 {
		t.Fatalf("expected p1 offset preserved, got %+v", co1)
	}

	// DeleteGroups
	dgRes, err := adm.DeleteGroups(ctx, group)
	if err != nil {
		t.Fatalf("DeleteGroups: %v", err)
	}
	if err := dgRes.Error(); err != nil {
		t.Fatalf("DeleteGroups error: %v", err)
	}
	listedAfter, err := adm.ListGroups(ctx)
	if err != nil {
		t.Fatalf("ListGroups after delete: %v", err)
	}
	if _, ok := listedAfter[group]; ok {
		t.Fatalf("group %q still present after DeleteGroups", group)
	}
}

func TestBrokerRestartPersistence(t *testing.T) {
	bin := resolveNomakBin(t)
	dataDir := t.TempDir()

	topic := "franz-restart-topic"
	group := "franz-restart-group"

	// Session 1: create topic with config, produce 30 records, consume & commit all 30, then stop cleanly.
	bp1 := startBroker(t, bin, dataDir)
	{
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		adminCl, adm := newAdmin(t, bp1.addr)
		createTopic(t, ctx, adm, topic, 2, map[string]*string{
			"retention.ms": strPtr("1234567"),
		})

		prod, err := kgo.NewClient(
			kgo.SeedBrokers(bp1.addr),
			kgo.ProducerBatchCompression(kgo.ZstdCompression()),
		)
		if err != nil {
			t.Fatalf("session 1 producer: %v", err)
		}
		var recs []*kgo.Record
		for i := 0; i < 30; i++ {
			recs = append(recs, &kgo.Record{
				Topic: topic,
				Key:   []byte(fmt.Sprintf("rk-%d", i)),
				Value: []byte(fmt.Sprintf("rv-%03d", i)),
			})
		}
		if err := prod.ProduceSync(ctx, recs...).FirstErr(); err != nil {
			t.Fatalf("session 1 produce: %v", err)
		}
		prod.Close()

		cons, err := kgo.NewClient(
			kgo.SeedBrokers(bp1.addr),
			kgo.ConsumerGroup(group),
			kgo.ConsumeTopics(topic),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			kgo.DisableAutoCommit(),
		)
		if err != nil {
			t.Fatalf("session 1 consumer: %v", err)
		}
		_ = consumeExact(t, ctx, cons, 30)
		if err := cons.CommitUncommittedOffsets(ctx); err != nil {
			t.Fatalf("session 1 commit: %v", err)
		}
		cons.Close()
		adminCl.Close()
	}
	bp1.stop(t)

	// Session 2: restart nomak on the same dataDir and verify topics, configs, data, and committed offsets survive.
	bp2 := startBroker(t, bin, dataDir)
	defer bp2.stop(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	adminCl2, adm2 := newAdmin(t, bp2.addr)
	defer adminCl2.Close()

	tcfgs, err := adm2.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		t.Fatalf("session 2 DescribeTopicConfigs: %v", err)
	}
	rc, err := tcfgs.On(topic, nil)
	if err != nil {
		t.Fatalf("session 2 DescribeTopicConfigs.On: %v", err)
	}
	foundCfg := false
	for _, c := range rc.Configs {
		if c.Key == "retention.ms" && c.Value != nil && *c.Value == "1234567" {
			foundCfg = true
		}
	}
	if !foundCfg {
		t.Fatalf("topic config retention.ms=1234567 lost across restart: %+v", rc.Configs)
	}

	committed, err := adm2.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatalf("session 2 FetchOffsets: %v", err)
	}
	var sumCommitted int64
	for p := int32(0); p < 2; p++ {
		co, ok := committed.Lookup(topic, p)
		if !ok || co.Err != nil {
			t.Fatalf("session 2 missing committed offset for p%d: %+v", p, co)
		}
		sumCommitted += co.At
	}
	if sumCommitted != 30 {
		t.Fatalf("expected sumCommitted=30 after restart, got %d", sumCommitted)
	}

	// Produce 10 more records after restart and verify group consumer resumes at 30 and reads only the 10 new ones.
	prod2, err := kgo.NewClient(kgo.SeedBrokers(bp2.addr))
	if err != nil {
		t.Fatalf("session 2 producer: %v", err)
	}
	defer prod2.Close()
	wantNew := make(map[string]bool, 10)
	var more []*kgo.Record
	for i := 30; i < 40; i++ {
		v := fmt.Sprintf("rv-%03d", i)
		wantNew[v] = true
		more = append(more, &kgo.Record{
			Topic: topic,
			Key:   []byte(fmt.Sprintf("rk-%d", i)),
			Value: []byte(v),
		})
	}
	if err := prod2.ProduceSync(ctx, more...).FirstErr(); err != nil {
		t.Fatalf("session 2 produce: %v", err)
	}

	cons2, err := kgo.NewClient(
		kgo.SeedBrokers(bp2.addr),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		t.Fatalf("session 2 consumer: %v", err)
	}
	defer cons2.Close()
	gotNew := consumeExact(t, ctx, cons2, 10)
	for _, r := range gotNew {
		v := string(r.Value)
		if !wantNew[v] {
			t.Fatalf("post-restart consumer received unexpected record %q", v)
		}
		delete(wantNew, v)
	}
	if len(wantNew) != 0 {
		t.Fatalf("post-restart consumer missed records: %v", wantNew)
	}

	// Verify all 40 records are readable from offset 0.
	readAll, err := kgo.NewClient(
		kgo.SeedBrokers(bp2.addr),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("session 2 readAll: %v", err)
	}
	defer readAll.Close()
	allRecs := consumeExact(t, ctx, readAll, 40)
	if len(allRecs) != 40 {
		t.Fatalf("expected 40 total records after restart, got %d", len(allRecs))
	}

	// Ensure no extra records are waiting.
	shortCtx, shortCancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer shortCancel()
	extra := readAll.PollFetches(shortCtx)
	if extra.NumRecords() != 0 {
		t.Fatalf("expected 0 extra records, got %d", extra.NumRecords())
	}
	if err := extra.Err(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected error polling empty tail: %v", err)
	}
}

type groupManageErrHook struct {
	mu   sync.Mutex
	errs []error
}

func (h *groupManageErrHook) OnGroupManageError(err error) {
	h.mu.Lock()
	h.errs = append(h.errs, err)
	h.mu.Unlock()
}

func (h *groupManageErrHook) snapshot() []error {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]error, len(h.errs))
	copy(out, h.errs)
	return out
}

func TestConcurrentConsumerGroupJoin(t *testing.T) {
	bin := resolveNomakBin(t)
	bp := startBroker(t, bin, t.TempDir())
	defer bp.stop(t)

	const numPartitions = 16
	const recsPerPart = 10
	const totalRecs = numPartitions * recsPerPart

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	adminCl, adm := newAdmin(t, bp.addr)
	defer adminCl.Close()

	for _, n := range []int{2, 4, 8} {
		t.Run(fmt.Sprintf("members_%d", n), func(t *testing.T) {
			topic := fmt.Sprintf("franz-concurrent-cg-%d", n)
			group := fmt.Sprintf("franz-concurrent-group-%d", n)
			createTopic(t, ctx, adm, topic, numPartitions, nil)

			prod, err := kgo.NewClient(
				kgo.SeedBrokers(bp.addr),
				kgo.RecordPartitioner(kgo.ManualPartitioner()),
			)
			if err != nil {
				t.Fatalf("new producer: %v", err)
			}
			expected := make(map[string]bool, totalRecs)
			var recs []*kgo.Record
			for p := int32(0); p < numPartitions; p++ {
				for j := 0; j < recsPerPart; j++ {
					v := fmt.Sprintf("m%d-p%02d-r%02d", n, p, j)
					expected[v] = true
					recs = append(recs, &kgo.Record{
						Topic:     topic,
						Partition: p,
						Value:     []byte(v),
					})
				}
			}
			if err := prod.ProduceSync(ctx, recs...).FirstErr(); err != nil {
				prod.Close()
				t.Fatalf("produce: %v", err)
			}
			prod.Close()

			var mu sync.Mutex
			assigned := make([][]int32, n)
			seen := make(map[string]int, totalRecs)
			seenByMember := make([]int, n)
			hooks := make([]*groupManageErrHook, n)
			clients := make([]*kgo.Client, n)

			start := make(chan struct{})
			var wg sync.WaitGroup
			subCtx, subCancel := context.WithTimeout(ctx, 20*time.Second)
			defer subCancel()
			pollErrs := make(chan error, n)

			for i := 0; i < n; i++ {
				idx := i
				h := &groupManageErrHook{}
				hooks[idx] = h
				cl, err := kgo.NewClient(
					kgo.SeedBrokers(bp.addr),
					kgo.ClientID(fmt.Sprintf("concurrent-%d-%d", n, idx)),
					kgo.ConsumerGroup(group),
					kgo.Balancers(kgo.RangeBalancer()),
					kgo.ConsumeTopics(topic),
					kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
					kgo.DisableAutoCommit(),
					kgo.WithHooks(h),
					kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
						parts := append([]int32(nil), m[topic]...)
						mu.Lock()
						assigned[idx] = parts
						mu.Unlock()
					}),
					kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
						if len(m[topic]) == 0 {
							return
						}
						mu.Lock()
						assigned[idx] = nil
						mu.Unlock()
					}),
					kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, _ map[string][]int32) {
						mu.Lock()
						assigned[idx] = nil
						mu.Unlock()
					}),
				)
				if err != nil {
					t.Fatalf("new consumer %d: %v", idx, err)
				}
				clients[idx] = cl
			}
			defer func() {
				subCancel()
				for _, cl := range clients {
					cl.Close()
				}
			}()

			for i := 0; i < n; i++ {
				idx := i
				cl := clients[idx]
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					for {
						fetches := cl.PollFetches(subCtx)
						if errs := fetches.Errors(); len(errs) > 0 {
							for _, fe := range errs {
								if errors.Is(fe.Err, context.Canceled) || errors.Is(fe.Err, context.DeadlineExceeded) {
									return
								}
								pollErrs <- fmt.Errorf("consumer %d fetch error: %v", idx, fe.Err)
								return
							}
						}
						mu.Lock()
						fetches.EachRecord(func(r *kgo.Record) {
							v := string(r.Value)
							seen[v]++
							seenByMember[idx]++
						})
						done := len(seen) >= totalRecs
						mu.Unlock()
						if done {
							// Keep polling until canceled so we don't trigger a rebalance while peers finish joining.
							return
						}
					}
				}()
			}

			close(start)

			deadline := time.Now().Add(15 * time.Second)
			var lastDiag string
			settled := false
			for time.Now().Before(deadline) {
				select {
				case err := <-pollErrs:
					t.Fatalf("%v", err)
				default:
				}
				mu.Lock()
				owner := make(map[int32]int, numPartitions)
				overlap := false
				emptyMembers := 0
				for i := 0; i < n; i++ {
					if len(assigned[i]) == 0 {
						emptyMembers++
					}
					for _, p := range assigned[i] {
						if prev, exists := owner[p]; exists {
							overlap = true
							lastDiag = fmt.Sprintf("partition %d owned by both %d and %d", p, prev, i)
						}
						owner[p] = i
					}
				}
				gotAll := len(seen) == totalRecs
				if !overlap && emptyMembers == 0 && len(owner) == numPartitions && gotAll {
					settled = true
				} else {
					lastDiag = fmt.Sprintf("overlap=%v emptyMembers=%d assignedParts=%d/%d seen=%d/%d assigned=%v",
						overlap, emptyMembers, len(owner), numPartitions, len(seen), totalRecs, assigned)
				}
				mu.Unlock()
				if settled {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}

			for i, h := range hooks {
				if errs := h.snapshot(); len(errs) > 0 {
					t.Fatalf("consumer %d hit group manage errors: %v", i, errs)
				}
			}
			if !settled {
				t.Fatalf("group did not converge with valid non-overlapping assignment and full consumption: %s", lastDiag)
			}

			subCancel()
			wg.Wait()

			mu.Lock()
			defer mu.Unlock()
			if len(seen) != totalRecs {
				t.Fatalf("expected %d unique records consumed, got %d", totalRecs, len(seen))
			}
			for v, count := range seen {
				if !expected[v] {
					t.Fatalf("unexpected record %q", v)
				}
				if count < 1 {
					t.Fatalf("record %q consumed %d times (expected >= 1)", v, count)
				}
			}
			for i := 0; i < n; i++ {
				if len(assigned[i]) == 0 {
					t.Fatalf("consumer %d ended with empty assignment", i)
				}
			}
		})
	}
}

func TestSyncGroupBarrierAndRebalanceInProgress(t *testing.T) {
	bin := resolveNomakBin(t)
	bp := startBroker(t, bin, t.TempDir())
	defer bp.stop(t)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	newRawClient := func(id string) *kgo.Client {
		t.Helper()
		cl, err := kgo.NewClient(
			kgo.SeedBrokers(bp.addr),
			kgo.ClientID(id),
		)
		if err != nil {
			t.Fatalf("new client %s: %v", id, err)
		}
		return cl
	}
	joinStep1 := func(cl *kgo.Client, group string) string {
		t.Helper()
		req := kmsg.NewPtrJoinGroupRequest()
		req.Group = group
		req.SessionTimeoutMillis = 10000
		req.RebalanceTimeoutMillis = 15000
		req.ProtocolType = "consumer"
		proto := kmsg.NewJoinGroupRequestProtocol()
		proto.Name = "range"
		proto.Metadata = []byte{0x01}
		req.Protocols = append(req.Protocols, proto)
		resp, err := req.RequestWith(ctx, cl)
		if err != nil {
			t.Fatalf("JoinGroup step1: %v", err)
		}
		if resp.ErrorCode != 79 { // MEMBER_ID_REQUIRED
			t.Fatalf("expected MEMBER_ID_REQUIRED (79), got error=%d", resp.ErrorCode)
		}
		return resp.MemberID
	}
	joinStep2Async := func(cl *kgo.Client, group, memberID string) <-chan struct {
		resp *kmsg.JoinGroupResponse
		err  error
	} {
		ch := make(chan struct {
			resp *kmsg.JoinGroupResponse
			err  error
		}, 1)
		go func() {
			req := kmsg.NewPtrJoinGroupRequest()
			req.Group = group
			req.SessionTimeoutMillis = 10000
			req.RebalanceTimeoutMillis = 15000
			req.MemberID = memberID
			req.ProtocolType = "consumer"
			proto := kmsg.NewJoinGroupRequestProtocol()
			proto.Name = "range"
			proto.Metadata = []byte{0x01}
			req.Protocols = append(req.Protocols, proto)
			resp, err := req.RequestWith(ctx, cl)
			ch <- struct {
				resp *kmsg.JoinGroupResponse
				err  error
			}{resp, err}
		}()
		return ch
	}

	// Subtest 1: follower SyncGroup waits for leader SyncGroup and receives leader's assignment (never empty error=0).
	t.Run("follower_waits_for_leader", func(t *testing.T) {
		group := "raw-barrier-group"
		cl1 := newRawClient("raw-1")
		defer cl1.Close()
		cl2 := newRawClient("raw-2")
		defer cl2.Close()

		m1 := joinStep1(cl1, group)
		m2 := joinStep1(cl2, group)

		j1Ch := joinStep2Async(cl1, group, m1)
		j2Ch := joinStep2Async(cl2, group, m2)

		j1 := <-j1Ch
		j2 := <-j2Ch
		if j1.err != nil || j2.err != nil {
			t.Fatalf("JoinGroup errors: j1=%v j2=%v", j1.err, j2.err)
		}
		if j1.resp.ErrorCode != 0 || j2.resp.ErrorCode != 0 {
			t.Fatalf("JoinGroup error codes: j1=%d j2=%d", j1.resp.ErrorCode, j2.resp.ErrorCode)
		}
		if j1.resp.Generation != j2.resp.Generation {
			t.Fatalf("members got different generations: m1=%d m2=%d", j1.resp.Generation, j2.resp.Generation)
		}
		if j1.resp.LeaderID != j2.resp.LeaderID {
			t.Fatalf("members got different leaders: m1=%s m2=%s", j1.resp.LeaderID, j2.resp.LeaderID)
		}

		leaderCl, followerCl := cl1, cl2
		leaderID, followerID := m1, m2
		leaderResp := j1.resp
		if j2.resp.LeaderID == m2 {
			leaderCl, followerCl = cl2, cl1
			leaderID, followerID = m2, m1
			leaderResp = j2.resp
		}
		if len(leaderResp.Members) != 2 {
			t.Fatalf("expected leader to see 2 members, got %d", len(leaderResp.Members))
		}

		// Follower sends SyncGroup BEFORE leader.
		syncFollowerCh := make(chan struct {
			resp *kmsg.SyncGroupResponse
			err  error
		}, 1)
		go func() {
			req := kmsg.NewPtrSyncGroupRequest()
			req.Group = group
			req.Generation = leaderResp.Generation
			req.MemberID = followerID
			req.ProtocolType = kmsg.StringPtr("consumer")
			req.Protocol = kmsg.StringPtr("range")
			resp, err := req.RequestWith(ctx, followerCl)
			syncFollowerCh <- struct {
				resp *kmsg.SyncGroupResponse
				err  error
			}{resp, err}
		}()

		select {
		case early := <-syncFollowerCh:
			t.Fatalf("follower SyncGroup returned BEFORE leader synced: err=%v code=%d assignment_len=%d",
				early.err, early.resp.ErrorCode, len(early.resp.MemberAssignment))
		case <-time.After(200 * time.Millisecond):
		}

		// Leader sends SyncGroup with distinct non-empty assignments.
		leaderAssign := []byte{0x00, 0x01, 0xAA, 0xBB}
		followerAssign := []byte{0x00, 0x01, 0xCC, 0xDD}
		lsReq := kmsg.NewPtrSyncGroupRequest()
		lsReq.Group = group
		lsReq.Generation = leaderResp.Generation
		lsReq.MemberID = leaderID
		lsReq.ProtocolType = kmsg.StringPtr("consumer")
		lsReq.Protocol = kmsg.StringPtr("range")
		a1 := kmsg.NewSyncGroupRequestGroupAssignment()
		a1.MemberID = leaderID
		a1.MemberAssignment = leaderAssign
		a2 := kmsg.NewSyncGroupRequestGroupAssignment()
		a2.MemberID = followerID
		a2.MemberAssignment = followerAssign
		lsReq.GroupAssignment = append(lsReq.GroupAssignment, a1, a2)

		lsResp, err := lsReq.RequestWith(ctx, leaderCl)
		if err != nil || lsResp.ErrorCode != 0 {
			t.Fatalf("leader SyncGroup failed: err=%v code=%d", err, lsResp.ErrorCode)
		}
		if !bytes.Equal(lsResp.MemberAssignment, leaderAssign) {
			t.Fatalf("leader assignment mismatch: got=%x want=%x", lsResp.MemberAssignment, leaderAssign)
		}

		fs := <-syncFollowerCh
		if fs.err != nil || fs.resp.ErrorCode != 0 {
			t.Fatalf("follower SyncGroup failed: err=%v code=%d", fs.err, fs.resp.ErrorCode)
		}
		if !bytes.Equal(fs.resp.MemberAssignment, followerAssign) {
			t.Fatalf("follower assignment mismatch: got=%x want=%x", fs.resp.MemberAssignment, followerAssign)
		}
	})

	// Subtest 2: a waiting follower SyncGroup receives REBALANCE_IN_PROGRESS when a new member triggers rebalance.
	t.Run("waiting_sync_aborted_with_rebalance_in_progress", func(t *testing.T) {
		group := "raw-rebalance-abort"
		cl1 := newRawClient("raw-a1")
		defer cl1.Close()
		cl2 := newRawClient("raw-a2")
		defer cl2.Close()
		cl3 := newRawClient("raw-a3")
		defer cl3.Close()

		m1 := joinStep1(cl1, group)
		m2 := joinStep1(cl2, group)
		j1Ch := joinStep2Async(cl1, group, m1)
		j2Ch := joinStep2Async(cl2, group, m2)
		j1 := <-j1Ch
		j2 := <-j2Ch
		if j1.err != nil || j2.err != nil || j1.resp.ErrorCode != 0 || j2.resp.ErrorCode != 0 {
			t.Fatalf("initial JoinGroup failed: j1=(%v,%d) j2=(%v,%d)", j1.err, j1.resp.ErrorCode, j2.err, j2.resp.ErrorCode)
		}

		followerCl := cl2
		followerID := m2
		if j2.resp.LeaderID == m2 {
			followerCl = cl1
			followerID = m1
		}

		syncFollowerCh := make(chan struct {
			resp *kmsg.SyncGroupResponse
			err  error
		}, 1)
		go func() {
			req := kmsg.NewPtrSyncGroupRequest()
			req.Group = group
			req.Generation = j1.resp.Generation
			req.MemberID = followerID
			req.ProtocolType = kmsg.StringPtr("consumer")
			req.Protocol = kmsg.StringPtr("range")
			resp, err := req.RequestWith(ctx, followerCl)
			syncFollowerCh <- struct {
				resp *kmsg.SyncGroupResponse
				err  error
			}{resp, err}
		}()

		time.Sleep(150 * time.Millisecond)

		// m3 starts joining -> triggers PreparingRebalance -> waiting follower SyncGroup MUST get REBALANCE_IN_PROGRESS (27).
		m3 := joinStep1(cl3, group)
		_ = joinStep2Async(cl3, group, m3)

		select {
		case fs := <-syncFollowerCh:
			if fs.err != nil {
				t.Fatalf("follower SyncGroup transport error: %v", fs.err)
			}
			if fs.resp.ErrorCode != 27 { // REBALANCE_IN_PROGRESS
				t.Fatalf("expected REBALANCE_IN_PROGRESS (27), got code=%d assignment_len=%d",
					fs.resp.ErrorCode, len(fs.resp.MemberAssignment))
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("waiting follower SyncGroup was not aborted with REBALANCE_IN_PROGRESS")
		}
	})
}

func sendRawFrame(t *testing.T, conn net.Conn, apiKey, apiVer int16, corrID int32, clientID string, req kmsg.Request) {
	t.Helper()
	var buf []byte
	buf = append(buf, 0, 0, 0, 0) // frame size placeholder
	buf = binary.BigEndian.AppendUint16(buf, uint16(apiKey))
	buf = binary.BigEndian.AppendUint16(buf, uint16(apiVer))
	buf = binary.BigEndian.AppendUint32(buf, uint32(corrID))
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(clientID)))
	buf = append(buf, clientID...)
	if req.IsFlexible() {
		buf = append(buf, 0) // empty request header tagged fields (header v2)
	}
	buf = req.AppendTo(buf)
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(buf)-4))
	if _, err := conn.Write(buf); err != nil {
		t.Fatalf("write frame key=%d corr=%d: %v", apiKey, corrID, err)
	}
}

func readRawRespHeader(t *testing.T, conn net.Conn) (corrID int32, payload []byte) {
	t.Helper()
	var lenBuf [4]byte
	if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
		t.Fatalf("read response len: %v", err)
	}
	n := binary.BigEndian.Uint32(lenBuf[:])
	payload = make([]byte, n)
	if _, err := io.ReadFull(conn, payload); err != nil {
		t.Fatalf("read response body (%d bytes): %v", n, err)
	}
	corrID = int32(binary.BigEndian.Uint32(payload[0:4]))
	return corrID, payload
}

func TestJoinGroupPipelinedLeaveGroupFIFO(t *testing.T) {
	bin := resolveNomakBin(t)
	bp := startBroker(t, bin, t.TempDir())
	defer bp.stop(t)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Create pending member m2 so m1's JoinGroup is parked in PreparingRebalance.
	cl2, err := kgo.NewClient(kgo.SeedBrokers(bp.addr), kgo.ClientID("fifo-m2"))
	if err != nil {
		t.Fatalf("new cl2: %v", err)
	}
	defer cl2.Close()

	group := "fifo-pipeline-group"
	j2 := kmsg.NewPtrJoinGroupRequest()
	j2.Group = group
	j2.SessionTimeoutMillis = 10000
	j2.RebalanceTimeoutMillis = 15000
	j2.ProtocolType = "consumer"
	p2 := kmsg.NewJoinGroupRequestProtocol()
	p2.Name = "range"
	p2.Metadata = []byte{0x01}
	j2.Protocols = append(j2.Protocols, p2)
	j2Resp, err := j2.RequestWith(ctx, cl2)
	if err != nil || j2Resp.ErrorCode != 79 {
		t.Fatalf("expected MEMBER_ID_REQUIRED for m2, got err=%v code=%d", err, j2Resp.ErrorCode)
	}

	// Open a raw TCP socket for m1 so we can pipeline JoinGroup(corr=10) + LeaveGroup(corr=11).
	conn, err := net.DialTimeout("tcp", bp.addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial broker: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	// Step 1: JoinGroup("") -> MEMBER_ID_REQUIRED (corr=1)
	j1s1 := kmsg.NewPtrJoinGroupRequest()
	j1s1.Version = 9
	j1s1.Group = group
	j1s1.SessionTimeoutMillis = 10000
	j1s1.RebalanceTimeoutMillis = 15000
	j1s1.ProtocolType = "consumer"
	p1 := kmsg.NewJoinGroupRequestProtocol()
	p1.Name = "range"
	p1.Metadata = []byte{0x01}
	j1s1.Protocols = append(j1s1.Protocols, p1)
	sendRawFrame(t, conn, j1s1.Key(), j1s1.Version, 1, "fifo-m1", j1s1)
	c1, body1 := readRawRespHeader(t, conn)
	if c1 != 1 {
		t.Fatalf("step1 corr mismatch: got %d want 1", c1)
	}
	r1 := kmsg.NewPtrJoinGroupResponse()
	r1.Version = 9
	// Flexible response header v1 has 1 byte empty tagged fields after correlation id.
	if err := r1.ReadFrom(body1[5:]); err != nil {
		t.Fatalf("decode step1 JoinGroupResponse: %v", err)
	}
	if r1.ErrorCode != 79 {
		t.Fatalf("expected MEMBER_ID_REQUIRED (79) for m1, got %d", r1.ErrorCode)
	}
	m1 := r1.MemberID

	// Step 2: Pipeline JoinGroup(m1, corr=10) followed immediately by LeaveGroup(m1, corr=11).
	j1s2 := kmsg.NewPtrJoinGroupRequest()
	j1s2.Version = 9
	j1s2.Group = group
	j1s2.SessionTimeoutMillis = 10000
	j1s2.RebalanceTimeoutMillis = 15000
	j1s2.MemberID = m1
	j1s2.ProtocolType = "consumer"
	j1s2.Protocols = append(j1s2.Protocols, p1)

	lg := kmsg.NewPtrLeaveGroupRequest()
	lg.Version = 5
	lg.Group = group
	lm := kmsg.NewLeaveGroupRequestMember()
	lm.MemberID = m1
	lg.Members = append(lg.Members, lm)

	sendRawFrame(t, conn, j1s2.Key(), j1s2.Version, 10, "fifo-m1", j1s2)
	sendRawFrame(t, conn, lg.Key(), lg.Version, 11, "fifo-m1", lg)

	// Responses MUST arrive in strict FIFO request order: corr=10 then corr=11.
	got1, _ := readRawRespHeader(t, conn)
	got2, _ := readRawRespHeader(t, conn)
	if got1 != 10 || got2 != 11 {
		t.Fatalf("out-of-order response correlation IDs: got (%d, %d), want (10, 11)", got1, got2)
	}
}

func startClusterBroker(
	t *testing.T,
	bin, dataDir string,
	brokerID int,
	kafkaPort, raftPort int,
	peersFlag string,
	shards int,
) *brokerProc {
	t.Helper()
	addr := fmt.Sprintf("127.0.0.1:%d", kafkaPort)
	bp := &brokerProc{
		bin:     bin,
		dataDir: dataDir,
		addr:    addr,
		port:    kafkaPort,
	}
	bp.cmd = exec.Command(
		bin,
		"serve",
		"--broker-id", strconv.Itoa(brokerID),
		"--listen", addr,
		"--advertised-host", "127.0.0.1",
		"--advertised-port", strconv.Itoa(kafkaPort),
		"--raft-listen", fmt.Sprintf("127.0.0.1:%d", raftPort),
		"--peers", peersFlag,
		"--shards", strconv.Itoa(shards),
		"--raft-tick-ms", "25",
		"--raft-election-min-ticks", "8",
		"--raft-election-max-ticks", "16",
		"--raft-heartbeat-ticks", "2",
		"--leader-rebalance-interval-ms", "500",
		"--data-dir", dataDir,
		"--no-auto-create-topics",
	)
	bp.cmd.Stdout = &bp.logs
	bp.cmd.Stderr = &bp.logs
	if err := bp.cmd.Start(); err != nil {
		t.Fatalf("start cluster broker %d: %v", brokerID, err)
	}
	t.Cleanup(func() { bp.stop(t) })

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 150*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return bp
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("cluster broker %d did not open %s in time; logs:\n%s", brokerID, addr, bp.logs.String())
	return bp
}

func TestMultiRaftClusterLeaderSpreadFailoverAndDeleteRecords(t *testing.T) {
	bin := resolveNomakBin(t)
	baseDir := t.TempDir()

	var kafkaPorts [3]int
	var raftPorts [3]int
	var peerSpecs []string
	for i := 0; i < 3; i++ {
		kafkaPorts[i] = freePort(t)
		raftPorts[i] = freePort(t)
		peerSpecs = append(peerSpecs, fmt.Sprintf("%d=127.0.0.1:%d@127.0.0.1:%d", i, raftPorts[i], kafkaPorts[i]))
	}
	peersFlag := strings.Join(peerSpecs, ",")

	var brokers [3]*brokerProc
	for i := 0; i < 3; i++ {
		brokers[i] = startClusterBroker(
			t,
			bin,
			filepath.Join(baseDir, fmt.Sprintf("node-%d", i)),
			i,
			kafkaPorts[i],
			raftPorts[i],
			peersFlag,
			2, // exercise thread-per-core sharded Multi-Raft (--shards 2)!
		)
	}

	seeds := []string{brokers[0].addr, brokers[1].addr, brokers[2].addr}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// Wait until Group 0 elects a controller across all 3 brokers.
	admClient, err := kgo.NewClient(kgo.SeedBrokers(seeds...))
	if err != nil {
		t.Fatalf("admin client: %v", err)
	}
	defer admClient.Close()
	adm := kadm.NewClient(admClient)

	ctrlReady := false
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		md, err := adm.Metadata(ctx)
		if err == nil && len(md.Brokers) == 3 && md.Controller >= 0 {
			ctrlReady = true
			break
		}
	}
	if !ctrlReady {
		t.Fatalf("Group 0 controller never elected; logs0:\n%s\nlogs1:\n%s\nlogs2:\n%s",
			brokers[0].logs.String(), brokers[1].logs.String(), brokers[2].logs.String())
	}

	const topic = "mr-orders"
	createRes, err := adm.CreateTopics(ctx, 6, 3, nil, topic)
	if err != nil {
		t.Fatalf("CreateTopics(%s): %v", topic, err)
	}
	if r, ok := createRes[topic]; !ok || r.Err != nil {
		t.Fatalf("CreateTopics(%s) response: %+v", topic, createRes)
	}

	// Wait for all 6 partition Raft groups to elect leaders spread across ALL 3 brokers!
	spreadOK := false
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		md, err := adm.Metadata(ctx, topic)
		if err != nil {
			continue
		}
		td, ok := md.Topics[topic]
		if !ok || td.Err != nil || len(td.Partitions) != 6 {
			continue
		}
		uniqueLeaders := make(map[int32]bool)
		allReady := true
		for _, p := range td.Partitions {
			if p.Err != nil || p.Leader < 0 || len(p.ISR) < 2 {
				allReady = false
				break
			}
			uniqueLeaders[p.Leader] = true
		}
		if allReady && len(uniqueLeaders) == 3 {
			spreadOK = true
			break
		}
	}
	if !spreadOK {
		t.Fatalf("expected 6 partitions of %s to spread leaders across all 3 brokers", topic)
	}

	// Produce 60 acks=all records spread across all 6 partitions (routed by franz-go to each partition leader).
	prod, err := kgo.NewClient(
		kgo.SeedBrokers(seeds...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.DisableIdempotentWrite(),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		t.Fatalf("producer client: %v", err)
	}
	defer prod.Close()

	want := make(map[string]bool, 90)
	var batch1 []*kgo.Record
	for i := 0; i < 60; i++ {
		v := fmt.Sprintf("pre-kill-%03d", i)
		want[v] = true
		batch1 = append(batch1, &kgo.Record{
			Topic:     topic,
			Partition: int32(i % 6),
			Value:     []byte(v),
		})
	}
	if err := prod.ProduceSync(ctx, batch1...).FirstErr(); err != nil {
		t.Fatalf("ProduceSync pre-kill (acks=all): %v", err)
	}

	// Kill broker 0 to trigger partition failover on broker 0's led partitions while brokers 1 & 2 stay up!
	brokers[0].stop(t)

	// Wait for all 6 partitions to have healthy leaders on brokers 1 or 2.
	failoverOK := false
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(75 * time.Millisecond) {
		md, err := adm.Metadata(ctx, topic)
		if err != nil {
			continue
		}
		td, ok := md.Topics[topic]
		if !ok || td.Err != nil || len(td.Partitions) != 6 {
			continue
		}
		okAll := true
		for _, p := range td.Partitions {
			if p.Err != nil || p.Leader <= 0 || len(p.ISR) < 2 {
				okAll = false
				break
			}
		}
		if okAll {
			failoverOK = true
			break
		}
	}
	if !failoverOK {
		t.Fatalf("partitions did not fail over away from killed broker 0 in time")
	}

	// Produce 30 more acks=all records after failover using surviving brokers!
	prod2, err := kgo.NewClient(
		kgo.SeedBrokers(brokers[1].addr, brokers[2].addr),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.DisableIdempotentWrite(),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err != nil {
		t.Fatalf("post-failover producer: %v", err)
	}
	defer prod2.Close()

	var batch2 []*kgo.Record
	for i := 0; i < 30; i++ {
		v := fmt.Sprintf("post-kill-%03d", i)
		want[v] = true
		batch2 = append(batch2, &kgo.Record{
			Topic:     topic,
			Partition: int32(i % 6),
			Value:     []byte(v),
		})
	}
	if err := prod2.ProduceSync(ctx, batch2...).FirstErr(); err != nil {
		t.Fatalf("ProduceSync post-kill (acks=all): %v", err)
	}

	// Consume all 90 records from offset 0 across all 6 partitions and verify zero data loss!
	cons, err := kgo.NewClient(
		kgo.SeedBrokers(brokers[1].addr, brokers[2].addr),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("consumer: %v", err)
	}
	defer cons.Close()

	got := consumeExact(t, ctx, cons, 90)
	for _, r := range got {
		v := string(r.Value)
		if !want[v] {
			t.Fatalf("unexpected record %q on p%d@%d", v, r.Partition, r.Offset)
		}
		delete(want, v)
	}
	if len(want) != 0 {
		t.Fatalf("missing %d acknowledged records after leader kill!", len(want))
	}

	// Exercise Kafka DeleteRecords (API 21) via kadm on partition 1 (hosted on Worker Shard 1!).
	delOffsets := make(kadm.Offsets)
	delOffsets.Add(kadm.Offset{Topic: topic, Partition: 1, At: 5})
	adm2Client, err := kgo.NewClient(kgo.SeedBrokers(brokers[1].addr, brokers[2].addr))
	if err != nil {
		t.Fatalf("adm2 client: %v", err)
	}
	defer adm2Client.Close()
	adm2 := kadm.NewClient(adm2Client)

	delResp, err := adm2.DeleteRecords(ctx, delOffsets)
	if err != nil {
		t.Fatalf("DeleteRecords: %v", err)
	}
	dr, ok := delResp.Lookup(topic, 1)
	if !ok || dr.Err != nil || dr.LowWatermark != 5 {
		t.Fatalf("expected DeleteRecords(p1, 5) low_watermark=5, got %+v (ok=%v)", dr, ok)
	}

	startOffs, err := adm2.ListStartOffsets(ctx, topic)
	if err != nil {
		t.Fatalf("ListStartOffsets: %v", err)
	}
	so, ok := startOffs.Lookup(topic, 1)
	if !ok || so.Err != nil || so.Offset != 5 {
		t.Fatalf("expected start offset 5 after DeleteRecords, got %+v (ok=%v)", so, ok)
	}
}
