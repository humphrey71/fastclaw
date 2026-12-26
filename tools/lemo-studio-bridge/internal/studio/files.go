package studio

import (
	"archive/zip"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/fastclaw"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/store"
)

// FileProxy signs short-lived download URLs, caches E2B workspace files locally for HTTP Range playback,
// and streams on-demand ZIP archives of all session artifacts.
type FileProxy struct {
	signingSecret string
	publicURL     string
	cacheDir      string
	maxBytes      int64
	agentID       string
	fc            *fastclaw.Client

	mu       sync.Mutex
	inFlight map[string]*cacheFlight
}

type cacheFlight struct {
	done chan struct{}
	err  error
}

// NewFileProxy initializes the disk-backed Range cache and URL signer.
func NewFileProxy(signingSecret, publicURL, dataDir string, maxBytes int64, agentID string, fc *fastclaw.Client) (*FileProxy, error) {
	cacheDir := filepath.Join(dataDir, "filecache")
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return nil, fmt.Errorf("create file cache dir: %w", err)
	}
	return &FileProxy{
		signingSecret: signingSecret,
		publicURL:     strings.TrimRight(publicURL, "/"),
		cacheDir:      cacheDir,
		maxBytes:      maxBytes,
		agentID:       agentID,
		fc:            fc,
		inFlight:      map[string]*cacheFlight{},
	}, nil
}

// SignFileURL mints a time-limited HMAC URL for direct <img>/<video>/<a> loading without custom headers.
func (fp *FileProxy) SignFileURL(sessionID, relPath string, ttl time.Duration) string {
	clean := cleanRelPath(relPath)
	exp := time.Now().Add(ttl).Unix()
	sig := fp.computeSig("file", sessionID, clean, exp)
	segs := strings.Split(clean, "/")
	for i, seg := range segs {
		segs[i] = url.PathEscape(seg)
	}
	base := fp.publicURL
	return fmt.Sprintf("%s/studio/api/sessions/%s/files/%s?exp=%d&sig=%s",
		base, url.PathEscape(sessionID), strings.Join(segs, "/"), exp, sig)
}

// SignBundleURL mints a time-limited HMAC URL for downloading the session's ZIP bundle.
func (fp *FileProxy) SignBundleURL(sessionID string, ttl time.Duration) string {
	exp := time.Now().Add(ttl).Unix()
	sig := fp.computeSig("bundle", sessionID, "", exp)
	return fmt.Sprintf("%s/studio/api/sessions/%s/bundle.zip?exp=%d&sig=%s",
		fp.publicURL, url.PathEscape(sessionID), exp, sig)
}

// VerifyFileSig checks a signed file or bundle URL query string.
func (fp *FileProxy) VerifySig(kind, sessionID, relPath, expStr, sig string) bool {
	if expStr == "" || sig == "" {
		return false
	}
	exp, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil || time.Now().Unix() > exp {
		return false
	}
	want := fp.computeSig(kind, sessionID, cleanRelPath(relPath), exp)
	return hmac.Equal([]byte(sig), []byte(want))
}

func (fp *FileProxy) computeSig(kind, sessionID, relPath string, exp int64) string {
	mac := hmac.New(sha256.New, []byte(fp.signingSecret))
	mac.Write([]byte(kind))
	mac.Write([]byte("\n"))
	mac.Write([]byte(sessionID))
	mac.Write([]byte("\n"))
	mac.Write([]byte(relPath))
	mac.Write([]byte("\n"))
	mac.Write([]byte(strconv.FormatInt(exp, 10)))
	return hex.EncodeToString(mac.Sum(nil))
}

// ServeArtifact fetches a workspace file from FastClaw (caching locally for instant Range scrubbing) and serves it.
func (fp *FileProxy) ServeArtifact(w http.ResponseWriter, r *http.Request, sess *store.Session, wallet *store.Wallet, relPath string) {
	clean := cleanRelPath(relPath)
	if clean == "" {
		http.Error(w, "invalid path", http.StatusBadRequest)
		return
	}

	var expectedMod time.Time
	var expectedSize int64 = -1
	if sess.Artifacts != nil {
		if art, ok := sess.Artifacts[clean]; ok {
			expectedMod = art.UpdatedAt
			expectedSize = art.Size
		}
	}

	localPath, contentType, err := fp.ensureCached(r.Context(), sess, wallet, clean, expectedSize, expectedMod)
	if err != nil {
		if apiErr, ok := err.(*fastclaw.APIError); ok && apiErr.StatusCode == http.StatusNotFound {
			http.Error(w, "file not found", http.StatusNotFound)
			return
		}
		slog.Warn("fetch session file failed", "session", sess.ID, "path", clean, "error", err)
		http.Error(w, "failed to load artifact", http.StatusBadGateway)
		return
	}

	f, err := os.Open(localPath)
	if err != nil {
		http.Error(w, "cache read failed", http.StatusInternalServerError)
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		http.Error(w, "cache stat failed", http.StatusInternalServerError)
		return
	}

	if contentType == "" {
		contentType = mime.TypeByExtension(path.Ext(clean))
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "private, max-age=300")
	dispType := "inline"
	if r.URL.Query().Get("download") == "1" {
		dispType = "attachment"
	}
	w.Header().Set("Content-Disposition", mime.FormatMediaType(dispType, map[string]string{"filename": path.Base(clean)}))
	http.ServeContent(w, r, path.Base(clean), info.ModTime(), f)
}

func (fp *FileProxy) ensureCached(ctx context.Context, sess *store.Session, wallet *store.Wallet, cleanPath string, expectedSize int64, expectedMod time.Time) (string, string, error) {
	key := cacheKey(sess.ID, cleanPath)
	dstPath := filepath.Join(fp.cacheDir, key+".bin")
	metaPath := filepath.Join(fp.cacheDir, key+".ct")

	if info, err := os.Stat(dstPath); err == nil {
		fresh := true
		if expectedSize >= 0 && info.Size() != expectedSize {
			fresh = false
		}
		if !expectedMod.IsZero() && info.ModTime().Before(expectedMod) {
			fresh = false
		}
		// Refresh active sessions' files every 20s if size/mtime unknown.
		if expectedSize < 0 && time.Since(info.ModTime()) > 20*time.Second {
			fresh = false
		}
		if fresh {
			ctBytes, _ := os.ReadFile(metaPath)
			return dstPath, strings.TrimSpace(string(ctBytes)), nil
		}
	}

	// Single-flight download per (session, path).
	fp.mu.Lock()
	if fl, ok := fp.inFlight[key]; ok {
		fp.mu.Unlock()
		select {
		case <-fl.done:
			if fl.err != nil {
				return "", "", fl.err
			}
			ctBytes, _ := os.ReadFile(metaPath)
			return dstPath, strings.TrimSpace(string(ctBytes)), nil
		case <-ctx.Done():
			return "", "", ctx.Err()
		}
	}
	fl := &cacheFlight{done: make(chan struct{})}
	fp.inFlight[key] = fl
	fp.mu.Unlock()

	defer func() {
		fp.mu.Lock()
		delete(fp.inFlight, key)
		fp.mu.Unlock()
		close(fl.done)
	}()

	fr, err := fp.fc.FetchSessionFile(ctx, fp.agentID, sess.FastClawSessionKey, wallet.FastClawEndUser, cleanPath)
	if err != nil {
		fl.err = err
		return "", "", err
	}
	defer fr.Body.Close()

	tmp := dstPath + ".tmp." + strconv.FormatInt(time.Now().UnixNano(), 10)
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		fl.err = err
		return "", "", err
	}
	if _, err := io.Copy(f, fr.Body); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		fl.err = err
		return "", "", err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		fl.err = err
		return "", "", err
	}
	if !fr.LastModified.IsZero() {
		_ = os.Chtimes(tmp, time.Now(), fr.LastModified)
	}
	if err := os.Rename(tmp, dstPath); err != nil {
		_ = os.Remove(tmp)
		fl.err = err
		return "", "", err
	}
	ct := fr.ContentType
	if ct == "" {
		ct = mime.TypeByExtension(path.Ext(cleanPath))
	}
	_ = os.WriteFile(metaPath, []byte(ct), 0o600)

	go fp.pruneCache()
	return dstPath, ct, nil
}

func (fp *FileProxy) pruneCache() {
	entries, err := os.ReadDir(fp.cacheDir)
	if err != nil {
		return
	}
	type item struct {
		name    string
		size    int64
		modTime time.Time
	}
	var files []item
	var total int64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".bin") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		files = append(files, item{name: e.Name(), size: info.Size(), modTime: info.ModTime()})
		total += info.Size()
	}
	if total <= fp.maxBytes {
		return
	}
	sort.Slice(files, func(i, j int) bool {
		return files[i].modTime.Before(files[j].modTime)
	})
	for _, it := range files {
		if total <= fp.maxBytes*8/10 {
			break
		}
		_ = os.Remove(filepath.Join(fp.cacheDir, it.name))
		_ = os.Remove(filepath.Join(fp.cacheDir, strings.TrimSuffix(it.name, ".bin")+".ct"))
		total -= it.size
	}
}

// ServeBundleZIP builds and streams a ZIP archive containing all discovered artifacts for sess.
// Already-compressed media (.mp4/.webm/.png/.jpg/.zip) uses Store mode to minimize CPU overhead.
func (fp *FileProxy) ServeBundleZIP(w http.ResponseWriter, r *http.Request, sess *store.Session, wallet *store.Wallet) {
	if len(sess.Artifacts) == 0 {
		http.Error(w, "no artifacts available yet", http.StatusNotFound)
		return
	}
	paths := make([]string, 0, len(sess.Artifacts))
	for p := range sess.Artifacts {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	filename := sanitizeFilename(sess.Title)
	if filename == "" {
		filename = sess.ID
	}
	w.Header().Set("Content-Type", "application/zip")
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{
		"filename": filename + "-bundle.zip",
	}))
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)

	zw := zip.NewWriter(w)
	defer zw.Close()

	for _, rel := range paths {
		fr, err := fp.fc.FetchSessionFile(r.Context(), fp.agentID, sess.FastClawSessionKey, wallet.FastClawEndUser, rel)
		if err != nil {
			slog.Warn("bundle zip: skipping missing file", "session", sess.ID, "path", rel, "error", err)
			continue
		}
		hdr := &zip.FileHeader{
			Name:     cleanRelPath(rel),
			Method:   zipMethodFor(rel),
			Modified: time.Now().UTC(),
		}
		if !fr.LastModified.IsZero() {
			hdr.Modified = fr.LastModified
		}
		entryWriter, err := zw.CreateHeader(hdr)
		if err != nil {
			fr.Body.Close()
			return
		}
		_, copyErr := io.Copy(entryWriter, fr.Body)
		fr.Body.Close()
		if copyErr != nil {
			return
		}
	}
}

func zipMethodFor(relPath string) uint16 {
	switch strings.ToLower(path.Ext(relPath)) {
	case ".mp4", ".webm", ".mov", ".png", ".jpg", ".jpeg", ".webp", ".gif", ".mp3", ".m4a", ".zip", ".gz":
		return zip.Store
	default:
		return zip.Deflate
	}
}

func cacheKey(sessionID, relPath string) string {
	sum := sha256.Sum256([]byte(sessionID + "|" + relPath))
	return hex.EncodeToString(sum[:16])
}

func cleanRelPath(p string) string {
	p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	p = strings.TrimPrefix(p, "/workspace/")
	p = strings.TrimLeft(p, "/")
	if p == "" {
		return ""
	}
	cleaned := path.Clean("/" + p)
	cleaned = strings.TrimPrefix(cleaned, "/")
	if cleaned == "" || cleaned == "." || strings.HasPrefix(cleaned, "..") {
		return ""
	}
	return cleaned
}

func sanitizeFilename(name string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(name) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		case r == ' ':
			b.WriteByte('-')
		}
		if b.Len() >= 40 {
			break
		}
	}
	return strings.Trim(b.String(), "-_")
}
