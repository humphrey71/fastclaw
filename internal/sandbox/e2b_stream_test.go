package sandbox

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastclaw-ai/fastclaw/internal/workspace"
)

type mockEnvdFile struct {
	data  []byte
	mtime string
}

// mockEnvdServer simulates the E2B envd HTTP API (/process.Process/Start,
// POST /files, GET /files) backed by an in-memory /workspace map so we can
// test Hydrate, StreamWorkspace, and SnapshotWorkspace end-to-end without
// hitting live E2B infrastructure.
type mockEnvdServer struct {
	mu                 sync.Mutex
	workspaceFiles     map[string]mockEnvdFile
	tmpFiles           map[string][]byte
	lastUploadLen      int64
	lastUploadPath     string
	lastHydrateEntries map[string][]byte
	findCalls          int32
	tarCalls           int32
	downloadCalls      int32
	lastTarFileList    []string
	server             *httptest.Server
}

func newMockEnvdServer(t *testing.T) *mockEnvdServer {
	t.Helper()
	m := &mockEnvdServer{
		workspaceFiles: make(map[string]mockEnvdFile),
		tmpFiles:       make(map[string][]byte),
	}
	m.server = httptest.NewServer(http.HandlerFunc(m.handle))
	t.Cleanup(m.server.Close)
	return m
}

func (m *mockEnvdServer) setFile(relPath string, data []byte, mtime string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]byte, len(data))
	copy(cp, data)
	m.workspaceFiles[relPath] = mockEnvdFile{data: cp, mtime: mtime}
}

func encodeConnectJSONFrame(flags byte, obj any) []byte {
	payload, _ := json.Marshal(obj)
	buf := make([]byte, 5+len(payload))
	buf[0] = flags
	binary.BigEndian.PutUint32(buf[1:5], uint32(len(payload)))
	copy(buf[5:], payload)
	return buf
}

func writeConnectExecResponse(w http.ResponseWriter, stdout, stderr string, exitCode int) {
	w.Header().Set("Content-Type", "application/connect+json")
	w.WriteHeader(http.StatusOK)
	if stdout != "" {
		// Split across multiple chunks to exercise multi-frame streaming.
		const chunk = 64
		for i := 0; i < len(stdout); i += chunk {
			end := i + chunk
			if end > len(stdout) {
				end = len(stdout)
			}
			w.Write(encodeConnectJSONFrame(0, map[string]any{
				"event": map[string]any{
					"data": map[string]any{
						"stdout": base64.StdEncoding.EncodeToString([]byte(stdout[i:end])),
					},
				},
			}))
		}
	}
	if stderr != "" {
		w.Write(encodeConnectJSONFrame(0, map[string]any{
			"event": map[string]any{
				"data": map[string]any{
					"stderr": base64.StdEncoding.EncodeToString([]byte(stderr)),
				},
			},
		}))
	}
	w.Write(encodeConnectJSONFrame(0, map[string]any{
		"event": map[string]any{
			"end": map[string]any{
				"exited": true,
				"status": fmt.Sprintf("exit status %d", exitCode),
			},
		},
	}))
	w.Write(encodeConnectJSONFrame(0x02, map[string]any{}))
}

func (m *mockEnvdServer) handle(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == "POST" && r.URL.Path == "/files":
		targetPath := r.URL.Query().Get("path")
		contentLen := r.ContentLength
		file, _, err := r.FormFile("file")
		if err != nil {
			http.Error(w, "bad multipart: "+err.Error(), http.StatusBadRequest)
			return
		}
		defer file.Close()
		data, err := io.ReadAll(file)
		if err != nil {
			http.Error(w, "read upload: "+err.Error(), http.StatusInternalServerError)
			return
		}
		m.mu.Lock()
		m.lastUploadLen = contentLen
		m.lastUploadPath = targetPath
		m.tmpFiles[targetPath] = data
		m.mu.Unlock()
		w.WriteHeader(http.StatusOK)

	case r.Method == "GET" && r.URL.Path == "/files":
		atomic.AddInt32(&m.downloadCalls, 1)
		targetPath := r.URL.Query().Get("path")
		m.mu.Lock()
		data, ok := m.tmpFiles[targetPath]
		m.mu.Unlock()
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write(data)

	case r.Method == "POST" && r.URL.Path == "/process.Process/Start":
		raw, _ := io.ReadAll(r.Body)
		if len(raw) < 5 {
			http.Error(w, "short connect envelope", http.StatusBadRequest)
			return
		}
		length := binary.BigEndian.Uint32(raw[1:5])
		var req struct {
			Process struct {
				Cmd  string   `json:"cmd"`
				Args []string `json:"args"`
			} `json:"process"`
		}
		if err := json.Unmarshal(raw[5:5+length], &req); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		cmd := ""
		if len(req.Process.Args) >= 2 {
			cmd = req.Process.Args[1]
		}
		m.handleExec(w, cmd)

	default:
		http.Error(w, "unknown route", http.StatusNotFound)
	}
}

func (m *mockEnvdServer) handleExec(w http.ResponseWriter, cmd string) {
	switch {
	case strings.Contains(cmd, "find /workspace"):
		atomic.AddInt32(&m.findCalls, 1)
		m.mu.Lock()
		keys := make([]string, 0, len(m.workspaceFiles))
		for k := range m.workspaceFiles {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var out strings.Builder
		for _, k := range keys {
			f := m.workspaceFiles[k]
			fmt.Fprintf(&out, "%d\t%s\t%s\n", len(f.data), f.mtime, k)
		}
		m.mu.Unlock()
		writeConnectExecResponse(w, out.String(), "", 0)

	case strings.Contains(cmd, "/tmp/fc-sync.tar.gz") && strings.Contains(cmd, "tar "):
		atomic.AddInt32(&m.tarCalls, 1)
		m.mu.Lock()
		rawList := m.tmpFiles["/tmp/fc-sync.list"]
		var requested []string
		for _, item := range strings.Split(string(rawList), "\x00") {
			if item == "" {
				continue
			}
			rel := strings.TrimPrefix(item, "./")
			requested = append(requested, rel)
		}
		m.lastTarFileList = append([]string(nil), requested...)

		var gzBuf bytes.Buffer
		gw := gzip.NewWriter(&gzBuf)
		tw := tar.NewWriter(gw)
		for _, rel := range requested {
			f, ok := m.workspaceFiles[rel]
			if !ok {
				continue
			}
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./" + rel,
				Mode:     0o644,
				Size:     int64(len(f.data)),
				Typeflag: tar.TypeReg,
				ModTime:  time.Now(),
			})
			_, _ = tw.Write(f.data)
		}
		_ = tw.Close()
		_ = gw.Close()
		m.tmpFiles["/tmp/fc-sync.tar.gz"] = gzBuf.Bytes()
		m.mu.Unlock()
		writeConnectExecResponse(w, "", "", 0)

	case strings.Contains(cmd, "tar -xzf /tmp/fc-hydrate.tar.gz"):
		m.mu.Lock()
		gzData := m.tmpFiles["/tmp/fc-hydrate.tar.gz"]
		entries := make(map[string][]byte)
		if len(gzData) > 0 {
			gr, err := gzip.NewReader(bytes.NewReader(gzData))
			if err == nil {
				tr := tar.NewReader(gr)
				for {
					hdr, err := tr.Next()
					if err == io.EOF {
						break
					}
					if err != nil {
						break
					}
					if hdr.Typeflag != tar.TypeReg {
						continue
					}
					data, _ := io.ReadAll(tr)
					entries[hdr.Name] = data
					if strings.HasPrefix(hdr.Name, "workspace/") {
						rel := strings.TrimPrefix(hdr.Name, "workspace/")
						m.workspaceFiles[rel] = mockEnvdFile{
							data:  data,
							mtime: "1700000001.0000000000",
						}
					}
				}
				gr.Close()
			}
		}
		m.lastHydrateEntries = entries
		delete(m.tmpFiles, "/tmp/fc-hydrate.tar.gz")
		m.mu.Unlock()
		writeConnectExecResponse(w, "", "", 0)

	case strings.HasPrefix(cmd, "rm -f /tmp/fc-sync"):
		m.mu.Lock()
		delete(m.tmpFiles, "/tmp/fc-sync.tar.gz")
		delete(m.tmpFiles, "/tmp/fc-sync.list")
		m.mu.Unlock()
		writeConnectExecResponse(w, "", "", 0)

	default:
		writeConnectExecResponse(w, "ok\n", "", 0)
	}
}

func TestE2BStreamWorkspace_IncrementalAndStreaming(t *testing.T) {
	srv := newMockEnvdServer(t)
	ex := &E2BExecutor{
		sandboxID:   "sbx-test",
		accessToken: "tok",
		client:      srv.server.Client(),
		envdBaseURL: srv.server.URL,
	}

	ws := workspace.NewLocalFS(t.TempDir())
	ctx := context.Background()

	// Seed sandbox with a multi-MB payload, a space/unicode filename, and
	// transient paths that must be excluded from sync.
	bigPayload := bytes.Repeat([]byte("frame-data-0123456789abcdef"), 128*1024) // ~3.3 MiB
	srv.setFile("film/render.bin", bigPayload, "1700000010.0")
	srv.setFile("film/scene 1 镜.json", []byte(`{"shot":1}`), "1700000010.0")
	srv.setFile("film/out/.video_segs-abc123/seg_0.mp4", []byte("temp-seg"), "1700000010.0")
	srv.setFile("node_modules/pkg/index.js", []byte("module.exports={}"), "1700000010.0")
	srv.setFile("pkg/__pycache__/mod.pyc", []byte("pyc"), "1700000010.0")
	srv.setFile("._resource_fork", []byte("mac"), "1700000010.0")
	srv.setFile(".fc-health", []byte(""), "1700000010.0")

	putAll := func() int {
		t.Helper()
		objs, _ := ws.List(ctx, "agt1", "", "sess1")
		existing := make(map[string]int64, len(objs))
		for _, o := range objs {
			existing[strings.TrimPrefix(o.Path, "/")] = o.Size
		}
		written := 0
		err := ex.StreamWorkspace(ctx,
			func(relPath string, size int64) bool {
				sz, ok := existing[relPath]
				return ok && sz == size
			},
			func(relPath string, size int64, r io.Reader) error {
				if err := ws.Put(ctx, "agt1", "", "sess1", relPath, r, size, ""); err != nil {
					return err
				}
				written++
				return nil
			},
		)
		if err != nil {
			t.Fatalf("StreamWorkspace failed: %v", err)
		}
		return written
	}

	// 1. Initial sync transfers only the 2 valid user files.
	if got := putAll(); got != 2 {
		t.Fatalf("initial sync wrote %d files, want 2", got)
	}
	if atomic.LoadInt32(&srv.tarCalls) != 1 || atomic.LoadInt32(&srv.downloadCalls) != 1 {
		t.Fatalf("expected 1 tar + 1 download on initial sync, got tar=%d dl=%d", srv.tarCalls, srv.downloadCalls)
	}
	// Verify big file arrived intact and excluded files did NOT arrive.
	rc, err := ws.Get(ctx, "agt1", "", "sess1", "film/render.bin")
	if err != nil {
		t.Fatalf("missing synced big file: %v", err)
	}
	gotBig, _ := io.ReadAll(rc)
	rc.Close()
	if !bytes.Equal(gotBig, bigPayload) {
		t.Fatalf("big file content mismatch: got %d bytes, want %d", len(gotBig), len(bigPayload))
	}
	if _, err := ws.Stat(ctx, "agt1", "", "sess1", "film/out/.video_segs-abc123/seg_0.mp4"); err == nil {
		t.Fatalf("excluded .video_segs-* file should not have been synced")
	}

	// 2. Second sync with no changes must do ZERO tar/download round-trips.
	if got := putAll(); got != 0 {
		t.Fatalf("no-op sync wrote %d files, want 0", got)
	}
	if atomic.LoadInt32(&srv.tarCalls) != 1 || atomic.LoadInt32(&srv.downloadCalls) != 1 {
		t.Fatalf("no-op sync should not tar/download; got tar=%d dl=%d", srv.tarCalls, srv.downloadCalls)
	}

	// 3. Same-size edit with newer mtime MUST still sync (and NOT re-sync big file).
	srv.setFile("film/scene 1 镜.json", []byte(`{"shot":2}`), "1700000020.0")
	if got := putAll(); got != 1 {
		t.Fatalf("same-size mtime edit wrote %d files, want 1", got)
	}
	srv.mu.Lock()
	tarList := append([]string(nil), srv.lastTarFileList...)
	srv.mu.Unlock()
	if len(tarList) != 1 || tarList[0] != "film/scene 1 镜.json" {
		t.Fatalf("expected only modified file in incremental tar, got %v", tarList)
	}
	rc2, err := ws.Get(ctx, "agt1", "", "sess1", "film/scene 1 镜.json")
	if err != nil {
		t.Fatalf("get updated file: %v", err)
	}
	gotJSON, _ := io.ReadAll(rc2)
	rc2.Close()
	if string(gotJSON) != `{"shot":2}` {
		t.Fatalf("updated content = %q, want %q", string(gotJSON), `{"shot":2}`)
	}

	// 4. Adding a brand new file only transfers the new file.
	srv.setFile("film/final.txt", []byte("done"), "1700000030.0")
	if got := putAll(); got != 1 {
		t.Fatalf("new file sync wrote %d files, want 1", got)
	}
	srv.mu.Lock()
	tarList = append([]string(nil), srv.lastTarFileList...)
	srv.mu.Unlock()
	if len(tarList) != 1 || tarList[0] != "film/final.txt" {
		t.Fatalf("expected only film/final.txt in tar, got %v", tarList)
	}

	// Verify temporary sync files were cleaned up on the sandbox.
	srv.mu.Lock()
	_, hasTar := srv.tmpFiles["/tmp/fc-sync.tar.gz"]
	_, hasList := srv.tmpFiles["/tmp/fc-sync.list"]
	srv.mu.Unlock()
	if hasTar || hasList {
		t.Fatalf("expected remote temp sync files cleaned up (hasTar=%v hasList=%v)", hasTar, hasList)
	}
}

func TestE2BHydrate_DiskBackedStreamingAndBaseline(t *testing.T) {
	srv := newMockEnvdServer(t)
	ctx := context.Background()

	ws := workspace.NewLocalFS(t.TempDir())
	bigMedia := bytes.Repeat([]byte("ABCDEFGH"), 256*1024) // 2 MiB (> smallCutoff)
	if err := ws.Put(ctx, "agt1", "", "sess1", "out/clip.bin", bytes.NewReader(bigMedia), int64(len(bigMedia)), ""); err != nil {
		t.Fatal(err)
	}
	if err := ws.Put(ctx, "agt1", "", "sess1", "notes.md", strings.NewReader("hello"), 5, ""); err != nil {
		t.Fatal(err)
	}
	// Pre-existing leftover temp dir in host store should be skipped during Hydrate.
	if err := ws.Put(ctx, "agt1", "", "sess1", "out/.video_segs-old/seg.mp4", strings.NewReader("junk"), 4, ""); err != nil {
		t.Fatal(err)
	}

	// Skill directory with SKILL.md (must be excluded) + helper script (included).
	skillRoot := t.TempDir()
	skillDir := filepath.Join(skillRoot, "demo-skill")
	if err := os.MkdirAll(skillDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte("secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(skillDir, "run.sh"), []byte("#!/bin/sh\necho hi\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	ex := &E2BExecutor{
		sandboxID:   "sbx-hydrate",
		accessToken: "tok",
		client:      srv.server.Client(),
		envdBaseURL: srv.server.URL,
	}
	ex.SetHydrationSources([]string{skillRoot}, ws, "agt1", "", "sess1")

	if err := ex.Hydrate(ctx); err != nil {
		t.Fatalf("Hydrate failed: %v", err)
	}

	srv.mu.Lock()
	uploadLen := srv.lastUploadLen
	uploadPath := srv.lastUploadPath
	hydrated := srv.lastHydrateEntries
	srv.mu.Unlock()

	if uploadPath != "/tmp/fc-hydrate.tar.gz" {
		t.Fatalf("upload path = %q, want /tmp/fc-hydrate.tar.gz", uploadPath)
	}
	if uploadLen <= 0 {
		t.Fatalf("expected explicit positive Content-Length on multipart upload, got %d", uploadLen)
	}
	if _, hasSecret := hydrated["skills/demo-skill/SKILL.md"]; hasSecret {
		t.Fatalf("SKILL.md must not be included in hydrate bundle")
	}
	if got := string(hydrated["skills/demo-skill/run.sh"]); !strings.Contains(got, "echo hi") {
		t.Fatalf("missing skill script in hydrate bundle: %q", got)
	}
	if !bytes.Equal(hydrated["workspace/out/clip.bin"], bigMedia) {
		t.Fatalf("hydrated big media mismatch (got %d bytes)", len(hydrated["workspace/out/clip.bin"]))
	}
	if _, hasJunk := hydrated["workspace/out/.video_segs-old/seg.mp4"]; hasJunk {
		t.Fatalf("leftover .video_segs-* file should not be hydrated")
	}

	// Hydrate seeded the baseline, so an immediate StreamWorkspace must transfer nothing.
	visited := 0
	if err := ex.StreamWorkspace(ctx, nil, func(relPath string, size int64, r io.Reader) error {
		visited++
		_, _ = io.Copy(io.Discard, r)
		return nil
	}); err != nil {
		t.Fatalf("StreamWorkspace after Hydrate failed: %v", err)
	}
	if visited != 0 || atomic.LoadInt32(&srv.tarCalls) != 0 {
		t.Fatalf("expected 0 transfers immediately after Hydrate; visited=%d tarCalls=%d", visited, srv.tarCalls)
	}
}

type streamingRemoteExecutor struct {
	fakeExecutor
	streamCalls   int32
	snapshotCalls int32
	files         map[string][]byte
}

func (s *streamingRemoteExecutor) IsRemoteWorkspace() {}

func (s *streamingRemoteExecutor) SnapshotWorkspace(ctx context.Context) (map[string][]byte, error) {
	atomic.AddInt32(&s.snapshotCalls, 1)
	return s.files, nil
}

func (s *streamingRemoteExecutor) StreamWorkspace(
	ctx context.Context,
	skip func(relPath string, size int64) bool,
	visit func(relPath string, size int64, r io.Reader) error,
) error {
	atomic.AddInt32(&s.streamCalls, 1)
	for rel, data := range s.files {
		if skip != nil && skip(rel, int64(len(data))) {
			continue
		}
		if err := visit(rel, int64(len(data)), bytes.NewReader(data)); err != nil {
			continue
		}
	}
	return nil
}

type streamingPool struct {
	fakePool
	current *streamingRemoteExecutor
}

func (p *streamingPool) Get(ctx context.Context, agentID, projectID, sessionID string) (Executor, error) {
	key := poolKey(agentID, projectID, sessionID)
	if _, ok := p.fakePool.live[key]; !ok {
		p.fakePool.live[key] = &p.current.fakeExecutor
	}
	return p.current, nil
}

func TestLifecycle_PostExecPrefersWorkspaceStreamer(t *testing.T) {
	ws := newFakeWorkspace()
	// Pre-populate one unchanged file in workspace store to verify batch skip.
	_ = ws.Put(context.Background(), "alice", "", "s1", "existing.txt", strings.NewReader("same"), 4, "")

	ex := &streamingRemoteExecutor{
		files: map[string][]byte{
			"existing.txt": []byte("same"),
			"new/out.png":  []byte("png-bytes"),
		},
	}
	pool := &streamingPool{fakePool: *newFakePool(), current: ex}

	lp := NewLifecyclePool(pool, time.Minute, time.Minute)
	lp.SetWorkspace(ws)
	lp.Start()
	defer lp.CloseAll()

	le, err := lp.Get(context.Background(), "alice", "", "s1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := le.Exec(context.Background(), "echo ok", time.Second); err != nil {
		t.Fatal(err)
	}

	if atomic.LoadInt32(&ex.streamCalls) != 1 {
		t.Fatalf("expected StreamWorkspace to be called once, got %d", ex.streamCalls)
	}
	if atomic.LoadInt32(&ex.snapshotCalls) != 0 {
		t.Fatalf("expected SnapshotWorkspace NOT to be called when WorkspaceStreamer is implemented, got %d", ex.snapshotCalls)
	}
	rc, err := ws.Get(context.Background(), "alice", "", "s1", "new/out.png")
	if err != nil {
		t.Fatalf("expected streamed file in store: %v", err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if string(got) != "png-bytes" {
		t.Fatalf("streamed file content = %q, want %q", string(got), "png-bytes")
	}
}

func TestReadConnectStream_MultiFrameAndErrors(t *testing.T) {
	var buf bytes.Buffer
	buf.Write(encodeConnectJSONFrame(0, map[string]any{
		"event": map[string]any{
			"data": map[string]any{
				"stdout": base64.StdEncoding.EncodeToString([]byte("hello ")),
			},
		},
	}))
	buf.Write(encodeConnectJSONFrame(0, map[string]any{
		"event": map[string]any{
			"data": map[string]any{
				"stdout": base64.StdEncoding.EncodeToString([]byte("world")),
				"stderr": base64.StdEncoding.EncodeToString([]byte("warn")),
			},
		},
	}))
	buf.Write(encodeConnectJSONFrame(0, map[string]any{
		"event": map[string]any{
			"end": map[string]any{
				"exited": true,
				"status": "exit status 0",
			},
		},
	}))
	buf.Write(encodeConnectJSONFrame(0x02, map[string]any{}))

	stdout, stderr, exitCode, exited, frames, _, err := readConnectStream(&buf)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if stdout != "hello world" || stderr != "warn" || exitCode != 0 || !exited || frames != 3 {
		t.Fatalf("unexpected result: stdout=%q stderr=%q exit=%d exited=%v frames=%d", stdout, stderr, exitCode, exited, frames)
	}

	// Truncated frame must return error.
	var trunc [7]byte
	trunc[0] = 0
	binary.BigEndian.PutUint32(trunc[1:5], 100)
	if _, _, _, _, _, _, err := readConnectStream(bytes.NewReader(trunc[:])); err == nil {
		t.Fatalf("expected error for truncated connect frame")
	}

	// Oversized frame header must fail safely without allocating.
	var huge [5]byte
	huge[0] = 0
	binary.BigEndian.PutUint32(huge[1:5], 128<<20)
	if _, _, _, _, _, _, err := readConnectStream(bytes.NewReader(huge[:])); err == nil {
		t.Fatalf("expected error for oversized connect frame")
	}
}
