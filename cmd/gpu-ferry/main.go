package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash"
	"hash/fnv"
	"io"
	"log"
	mrand "math/rand"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
)

const (
	version        = "0.2.0"
	frameMagic     = "FSND"
	udpMagic       = "FSU1"
	udpHeaderBytes = 26
	defaultToken   = "dev-token"
)

type StartRequest struct {
	Session     string `json:"session"`
	TotalFiles  int    `json:"total_files"`
	TotalDirs   int    `json:"total_dirs"`
	TotalGroups int    `json:"total_groups"`
	TotalBytes  int64  `json:"total_bytes"`
	StartedAt   string `json:"started_at"`
}

type StartResponse struct {
	Session string `json:"session"`
	Done    []int  `json:"done"`
}

type FinishRequest struct {
	Session string `json:"session"`
}

type BundleMeta struct {
	Session          string      `json:"session"`
	ID               int         `json:"id"`
	Compression      string      `json:"compression"`
	UncompressedSize int64       `json:"uncompressed_size"`
	PayloadSize      int64       `json:"payload_size"`
	Entries          []FileEntry `json:"entries"`
}

type FileEntry struct {
	Path          string `json:"path"`
	IsDir         bool   `json:"is_dir,omitempty"`
	Mode          uint32 `json:"mode"`
	ModTimeUnixNs int64  `json:"mod_time_unix_ns"`
	Offset        int64  `json:"offset,omitempty"`
	Size          int64  `json:"size"`
	TotalSize     int64  `json:"total_size"`
	PayloadOffset int64  `json:"payload_offset,omitempty"`
	Last          bool   `json:"last,omitempty"`
	SHA256        string `json:"sha256,omitempty"`
}

type StatusResponse struct {
	Session string `json:"session"`
	Done    []int  `json:"done"`
}

type ManifestResponse struct {
	Session     string `json:"session"`
	Source      string `json:"source"`
	TotalFiles  int    `json:"total_files"`
	TotalDirs   int    `json:"total_dirs"`
	TotalGroups int    `json:"total_groups"`
	TotalBytes  int64  `json:"total_bytes"`
	GroupBytes  int64  `json:"group_bytes"`
	Compress    string `json:"compress"`
	Verify      string `json:"verify"`
	StartedAt   string `json:"started_at"`
}

type UDPStartRequest struct {
	Meta          BundleMeta `json:"meta"`
	SessionHash   uint64     `json:"session_hash"`
	PacketPayload int        `json:"packet_payload"`
	PacketCount   int        `json:"packet_count"`
}

type UDPMissingResponse struct {
	Complete bool  `json:"complete"`
	Missing  []int `json:"missing"`
	Received int   `json:"received"`
	Total    int   `json:"total"`
}

type PlannedEntry struct {
	AbsPath       string
	RelPath       string
	IsDir         bool
	Mode          os.FileMode
	ModTimeUnixNs int64
	Offset        int64
	Size          int64
	TotalSize     int64
	Last          bool
}

type BundlePlan struct {
	ID      int
	Bytes   int64
	Entries []PlannedEntry
}

type BuiltBundle struct {
	Meta    BundleMeta
	Payload []byte
}

type ScanResult struct {
	Plans      []BundlePlan
	TotalFiles int
	TotalDirs  int
	TotalBytes int64
}

type Server struct {
	dest           string
	token          string
	once           bool
	doneCh         chan struct{}
	closeOnce      sync.Once
	mu             sync.Mutex
	sessions       map[string]*SessionState
	udpMu          sync.Mutex
	udpBundles     map[string]*UDPBundle
	udpFastMu      sync.Mutex
	udpFastBundles map[string]*UDPFastRecvBundle
}

type SourceServer struct {
	src            string
	token          string
	once           bool
	doneCh         chan struct{}
	closeOnce      sync.Once
	groupBytes     int64
	compress       string
	verify         string
	scan           ScanResult
	startedAt      time.Time
	udpFastMu      sync.Mutex
	udpFastBundles map[string]*UDPFastSendBundle
}

type SessionState struct {
	Session string
	Done    map[int]bool
	Dir     string
}

type UDPBundle struct {
	meta          BundleMeta
	sessionHash   uint64
	packetPayload int
	packetCount   int
	data          []byte
	received      []bool
	receivedCount int
	mu            sync.Mutex
}

func main() {
	log.SetFlags(0)
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	var err error
	switch os.Args[1] {
	case "gen-testdata":
		err = cmdGenTestdata(os.Args[2:])
	case "recv":
		err = cmdRecv(os.Args[2:])
	case "send":
		err = cmdSend(os.Args[2:])
	case "relay":
		err = cmdRelay(os.Args[2:])
	case "serve":
		err = cmdServe(os.Args[2:])
	case "pull":
		err = cmdPull(os.Args[2:])
	case "version":
		fmt.Println("gpu-ferry", version)
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		log.Fatal("error: ", err)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `gpu-ferry %s

Commands:
  gen-testdata   create many small test files
  recv           receive and extract bundles
  send           send a file or directory
  relay          relay pushed bundles to pull clients
  serve          serve a file or directory for pull mode
  pull           pull and extract from a serve endpoint

`, version)
}

func cmdGenTestdata(args []string) error {
	fs := flag.NewFlagSet("gen-testdata", flag.ExitOnError)
	dir := fs.String("dir", "testdata/random100", "output directory")
	sizeMB := fs.Int("size-mb", 100, "target data size in MiB")
	files := fs.Int("files", 10000, "number of files")
	kind := fs.String("kind", "mixed", "random, text, or mixed")
	seed := fs.Int64("seed", 1, "random seed")
	minSize := fs.Int("min-size", 1, "minimum file size")
	maxSize := fs.Int("max-size", 65536, "maximum file size")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *files <= 0 {
		return errors.New("files must be > 0")
	}
	if *sizeMB <= 0 {
		return errors.New("size-mb must be > 0")
	}
	if *minSize <= 0 || *maxSize < *minSize {
		return errors.New("invalid min/max size")
	}
	if err := os.RemoveAll(*dir); err != nil {
		return err
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		return err
	}

	r := mrand.New(mrand.NewSource(*seed))
	total := int64(*sizeMB) * 1024 * 1024
	sizes := randomSizes(r, *files, total, int64(*minSize), int64(*maxSize))
	start := time.Now()
	var written int64
	for i, sz := range sizes {
		sub := filepath.Join(*dir, fmt.Sprintf("%02d", i%100))
		if err := os.MkdirAll(sub, 0o755); err != nil {
			return err
		}
		path := filepath.Join(sub, fmt.Sprintf("file-%05d.bin", i))
		if err := writeTestFile(path, sz, *kind, r, i); err != nil {
			return err
		}
		written += sz
	}
	fmt.Printf("generated files=%d bytes=%d MiB=%.2f dir=%s elapsed=%s\n",
		*files, written, float64(written)/1024/1024, *dir, time.Since(start).Round(time.Millisecond))
	return nil
}

func randomSizes(r *mrand.Rand, files int, total, minSize, maxSize int64) []int64 {
	sizes := make([]int64, files)
	remaining := total
	for i := 0; i < files; i++ {
		left := int64(files - i)
		if left == 1 {
			if remaining < minSize {
				sizes[i] = minSize
			} else if remaining > maxSize {
				sizes[i] = maxSize
			} else {
				sizes[i] = remaining
			}
			break
		}
		maxForThis := remaining - minSize*(left-1)
		if maxForThis > maxSize {
			maxForThis = maxSize
		}
		if maxForThis < minSize {
			maxForThis = minSize
		}
		n := minSize + r.Int63n(maxForThis-minSize+1)
		sizes[i] = n
		remaining -= n
	}
	if remaining > 0 {
		for i := range sizes {
			add := maxSize - sizes[i]
			if add > remaining {
				add = remaining
			}
			sizes[i] += add
			remaining -= add
			if remaining == 0 {
				break
			}
		}
	}
	return sizes
}

func writeTestFile(path string, size int64, kind string, r *mrand.Rand, index int) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	switch kind {
	case "random":
		_, err = io.CopyN(f, rand.Reader, size)
		return err
	case "text":
		return writeTextLike(f, size, index)
	case "mixed":
		if index%3 == 0 {
			_, err = io.CopyN(f, rand.Reader, size)
			return err
		}
		return writeTextLike(f, size, index)
	default:
		return fmt.Errorf("unknown kind %q", kind)
	}
}

func writeTextLike(w io.Writer, size int64, index int) error {
	line := fmt.Sprintf(`{"file":%d,"label":"sample","value":12345,"text":"the quick brown fox jumps over the lazy dog","padding":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}%s`, index, "\n")
	var written int64
	for written < size {
		chunk := line
		if int64(len(chunk)) > size-written {
			chunk = chunk[:size-written]
		}
		n, err := io.WriteString(w, chunk)
		written += int64(n)
		if err != nil {
			return err
		}
	}
	return nil
}

func cmdRecv(args []string) error {
	fs := flag.NewFlagSet("recv", flag.ExitOnError)
	listen := fs.String("listen", ":4433", "TCP/HTTP listen address")
	udpListen := fs.String("udp-listen", "", "UDP listen address; defaults to -listen")
	udpPorts := fs.Int("udp-ports", 1, "number of sequential UDP listen ports")
	dir := fs.String("dir", "recv-out", "destination directory")
	token := fs.String("token", defaultToken, "shared token")
	once := fs.Bool("once", false, "exit after /finish")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *udpListen == "" {
		*udpListen = *listen
	}
	udpListenAddrs, err := expandUDPPortRange(*udpListen, *udpPorts)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		return err
	}
	s := &Server{
		dest:           *dir,
		token:          *token,
		once:           *once,
		doneCh:         make(chan struct{}),
		sessions:       make(map[string]*SessionState),
		udpBundles:     make(map[string]*UDPBundle),
		udpFastBundles: make(map[string]*UDPFastRecvBundle),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/start", s.handleStart)
	mux.HandleFunc("/status", s.handleStatus)
	mux.HandleFunc("/bundle", s.handleBundle)
	mux.HandleFunc("/finish", s.handleFinish)
	mux.HandleFunc("/udp/start", s.handleUDPStart)
	mux.HandleFunc("/udp/missing", s.handleUDPMissing)
	mux.HandleFunc("/udp/commit", s.handleUDPCommit)
	mux.HandleFunc("/udpfast/start", s.handleUDPFastStart)
	mux.HandleFunc("/udpfast/missing", s.handleUDPFastMissing)
	mux.HandleFunc("/udpfast/commit", s.handleUDPFastCommit)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok\n")) })

	httpServer := &http.Server{Addr: *listen, Handler: mux}
	errCh := make(chan error, 1+len(udpListenAddrs))
	go func() {
		log.Printf("gpu-ferry recv tcp=%s udp=%s dir=%s", *listen, describePortRange(udpListenAddrs), *dir)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	for _, addr := range udpListenAddrs {
		addr := addr
		go func() {
			if err := s.serveUDP(addr); err != nil {
				errCh <- err
			}
		}()
	}

	if *once {
		select {
		case err := <-errCh:
			return err
		case <-s.doneCh:
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = httpServer.Shutdown(ctx)
			return nil
		}
	}
	return <-errCh
}

func cmdServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	listen := fs.String("listen", ":4433", "TCP/HTTP listen address")
	udpListen := fs.String("udp-listen", "", "UDP listen address; defaults to -listen")
	udpPorts := fs.Int("udp-ports", 1, "number of sequential UDP listen ports")
	token := fs.String("token", defaultToken, "shared token")
	groupMB := fs.Int("group-mb", 16, "target uncompressed group size in MiB")
	compress := fs.String("compress", "auto", "off, zstd, or auto")
	verify := fs.String("verify", "sha256", "sha256 or none")
	once := fs.Bool("once", false, "exit after /finish")
	flagArgs, sources, err := splitServeArgs(args)
	if err != nil {
		return err
	}
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}
	if len(sources) != 1 {
		return errors.New("serve requires one source path")
	}
	if *udpListen == "" {
		*udpListen = *listen
	}
	udpListenAddrs, err := expandUDPPortRange(*udpListen, *udpPorts)
	if err != nil {
		return err
	}
	if *groupMB <= 0 {
		return errors.New("-group-mb must be > 0")
	}
	if *verify != "sha256" && *verify != "none" {
		return errors.New("-verify must be sha256 or none")
	}
	if *compress != "off" && *compress != "zstd" && *compress != "auto" {
		return errors.New("-compress must be off, zstd, or auto")
	}

	groupBytes := int64(*groupMB) * 1024 * 1024
	scan, err := planSource(sources[0], groupBytes)
	if err != nil {
		return err
	}
	abs, _ := filepath.Abs(sources[0])
	s := &SourceServer{
		src:            abs,
		token:          *token,
		once:           *once,
		doneCh:         make(chan struct{}),
		groupBytes:     groupBytes,
		compress:       *compress,
		verify:         *verify,
		scan:           scan,
		startedAt:      time.Now(),
		udpFastBundles: make(map[string]*UDPFastSendBundle),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/manifest", s.handleManifest)
	mux.HandleFunc("/bundle", s.handleServeBundle)
	mux.HandleFunc("/udpfast/pull/start", s.handleUDPFastPullStart)
	mux.HandleFunc("/udpfast/pull/repair", s.handleUDPFastPullRepair)
	mux.HandleFunc("/udpfast/pull/commit", s.handleUDPFastPullCommit)
	mux.HandleFunc("/finish", s.handleServeFinish)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok\n")) })

	httpServer := &http.Server{Addr: *listen, Handler: mux}
	errCh := make(chan error, 1+len(udpListenAddrs))
	go func() {
		log.Printf("gpu-ferry serve tcp=%s udp=%s src=%s files=%d dirs=%d bytes=%.2fMiB groups=%d",
			*listen, describePortRange(udpListenAddrs), abs, scan.TotalFiles, scan.TotalDirs, float64(scan.TotalBytes)/1024/1024, len(scan.Plans))
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	for _, addr := range udpListenAddrs {
		addr := addr
		go func() {
			if err := s.serveUDPFast(addr); err != nil {
				errCh <- err
			}
		}()
	}

	if *once {
		select {
		case err := <-errCh:
			return err
		case <-s.doneCh:
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = httpServer.Shutdown(ctx)
			return nil
		}
	}
	return <-errCh
}

func splitServeArgs(args []string) ([]string, []string, error) {
	valueFlags := map[string]bool{
		"-listen": true, "--listen": true,
		"-udp-listen": true, "--udp-listen": true,
		"-udp-ports": true, "--udp-ports": true,
		"-token": true, "--token": true,
		"-group-mb": true, "--group-mb": true,
		"-compress": true, "--compress": true,
		"-verify": true, "--verify": true,
	}
	return splitArgs(args, valueFlags)
}

func (s *SourceServer) authorized(w http.ResponseWriter, r *http.Request) bool {
	if s.token == "" {
		return true
	}
	if r.Header.Get("X-Gpu-Ferry-Token") == s.token {
		return true
	}
	http.Error(w, "unauthorized", http.StatusUnauthorized)
	return false
}

func (s *SourceServer) handleManifest(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	session := r.URL.Query().Get("session")
	if session == "" {
		http.Error(w, "missing session", http.StatusBadRequest)
		return
	}
	writeJSON(w, ManifestResponse{
		Session:     session,
		Source:      s.src,
		TotalFiles:  s.scan.TotalFiles,
		TotalDirs:   s.scan.TotalDirs,
		TotalGroups: len(s.scan.Plans),
		TotalBytes:  s.scan.TotalBytes,
		GroupBytes:  s.groupBytes,
		Compress:    s.compress,
		Verify:      s.verify,
		StartedAt:   s.startedAt.Format(time.RFC3339Nano),
	})
}

func (s *SourceServer) handleServeBundle(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	session := r.URL.Query().Get("session")
	if session == "" {
		http.Error(w, "missing session", http.StatusBadRequest)
		return
	}
	id, err := strconv.Atoi(r.URL.Query().Get("id"))
	if err != nil || id < 0 || id >= len(s.scan.Plans) {
		http.Error(w, "invalid id", http.StatusBadRequest)
		return
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer enc.Close()
	b, err := buildBundle(s.scan.Plans[id], session, s.compress, s.verify, enc)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	body, err := writeFrame(b.Meta, b.Payload)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	_, _ = w.Write(body)
}

func (s *SourceServer) handleServeFinish(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	var req FinishRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, map[string]any{"ok": true, "session": req.Session})
	if s.once {
		s.closeOnce.Do(func() { close(s.doneCh) })
	}
}

func (s *Server) authorized(w http.ResponseWriter, r *http.Request) bool {
	if s.token == "" {
		return true
	}
	if r.Header.Get("X-Gpu-Ferry-Token") == s.token {
		return true
	}
	http.Error(w, "unauthorized", http.StatusUnauthorized)
	return false
}

func (s *Server) handleStart(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	var req StartRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Session == "" {
		http.Error(w, "missing session", http.StatusBadRequest)
		return
	}
	st, err := s.getSession(req.Session)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	_ = writeJSONFile(filepath.Join(st.Dir, "session.json"), req)
	resp := StartResponse{Session: req.Session, Done: doneList(st.Done)}
	writeJSON(w, resp)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	session := r.URL.Query().Get("session")
	if session == "" {
		http.Error(w, "missing session", http.StatusBadRequest)
		return
	}
	st, err := s.getSession(session)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, StatusResponse{Session: session, Done: doneList(st.Done)})
}

func (s *Server) handleBundle(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	meta, payload, err := readFrame(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := s.extractBundle(meta, payload); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]any{"ok": true, "id": meta.ID})
}

func (s *Server) handleFinish(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	var req FinishRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	st, err := s.getSession(req.Session)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]any{"ok": true, "session": req.Session, "done": len(st.Done)})
	if s.once {
		s.closeOnce.Do(func() { close(s.doneCh) })
	}
}

func (s *Server) getSession(session string) (*SessionState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.sessions[session]; st != nil {
		return st, nil
	}
	dir := filepath.Join(s.dest, ".gpu-ferry-state", safeSession(session))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	st := &SessionState{Session: session, Dir: dir, Done: map[int]bool{}}
	entries, _ := os.ReadDir(dir)
	for _, ent := range entries {
		name := ent.Name()
		if strings.HasPrefix(name, "group-") && strings.HasSuffix(name, ".done") {
			idText := strings.TrimSuffix(strings.TrimPrefix(name, "group-"), ".done")
			id, err := strconv.Atoi(idText)
			if err == nil {
				st.Done[id] = true
			}
		}
	}
	s.sessions[session] = st
	return st, nil
}

func (s *Server) extractBundle(meta BundleMeta, payload []byte) error {
	st, err := s.getSession(meta.Session)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if st.Done[meta.ID] {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()

	var data []byte
	switch meta.Compression {
	case "none":
		data = payload
	case "zstd":
		dec, decErr := zstd.NewReader(nil)
		if decErr != nil {
			return decErr
		}
		data, err = dec.DecodeAll(payload, nil)
		dec.Close()
		if err != nil {
			return fmt.Errorf("zstd decode group %d: %w", meta.ID, err)
		}
	default:
		return fmt.Errorf("unknown compression %q", meta.Compression)
	}
	if int64(len(data)) != meta.UncompressedSize {
		return fmt.Errorf("group %d uncompressed size mismatch got=%d want=%d", meta.ID, len(data), meta.UncompressedSize)
	}

	for _, ent := range meta.Entries {
		rel, err := cleanRelPath(ent.Path)
		if err != nil {
			return err
		}
		target := filepath.Join(s.dest, rel)
		if ent.IsDir {
			if err := os.MkdirAll(target, os.FileMode(ent.Mode)&0o777); err != nil {
				return err
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		if ent.PayloadOffset < 0 || ent.Size < 0 || ent.PayloadOffset+ent.Size > int64(len(data)) {
			return fmt.Errorf("group %d invalid payload range for %s", meta.ID, ent.Path)
		}
		chunk := data[ent.PayloadOffset : ent.PayloadOffset+ent.Size]
		if ent.SHA256 != "" {
			sum := sha256.Sum256(chunk)
			if hex.EncodeToString(sum[:]) != ent.SHA256 {
				return fmt.Errorf("sha256 mismatch group=%d path=%s", meta.ID, ent.Path)
			}
		}
		f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY, os.FileMode(ent.Mode)&0o777)
		if err != nil {
			return err
		}
		if len(chunk) > 0 {
			_, err = f.WriteAt(chunk, ent.Offset)
		}
		if err == nil && ent.Last {
			err = f.Truncate(ent.TotalSize)
		}
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		if ent.Last {
			mod := time.Unix(0, ent.ModTimeUnixNs)
			_ = os.Chtimes(target, mod, mod)
			_ = os.Chmod(target, os.FileMode(ent.Mode)&0o777)
		}
	}

	donePath := filepath.Join(st.Dir, fmt.Sprintf("group-%06d.done", meta.ID))
	if err := os.WriteFile(donePath, []byte(time.Now().Format(time.RFC3339Nano)), 0o644); err != nil {
		return err
	}
	s.mu.Lock()
	st.Done[meta.ID] = true
	s.mu.Unlock()
	return nil
}

func cmdSend(args []string) error {
	fs := flag.NewFlagSet("send", flag.ExitOnError)
	to := fs.String("to", "", "receiver host:port")
	token := fs.String("token", defaultToken, "shared token")
	session := fs.String("session", "", "resume session id")
	mode := fs.String("mode", "tcp", "tcp, udp-lab, or udp-fast")
	parallel := fs.Int("parallel", runtime.NumCPU(), "parallel TCP workers")
	groupMB := fs.Int("group-mb", 16, "target uncompressed group size in MiB")
	compress := fs.String("compress", "auto", "off, zstd, or auto")
	verify := fs.String("verify", "sha256", "sha256 or none")
	rateMbps := fs.Float64("rate-mbps", 0, "udp-lab send rate limit; 0 means unlimited")
	udpPayload := fs.Int("udp-payload", 1180, "udp-lab payload bytes per packet")
	udpTo := fs.String("udp-to", "", "udp-lab data host:port; defaults to -to")
	udpPorts := fs.Int("udp-ports", 1, "number of sequential UDP data ports for udp-fast")
	flagArgs, sources, err := splitSendArgs(args)
	if err != nil {
		return err
	}
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}
	if len(sources) != 1 {
		return errors.New("send requires one source path")
	}
	if *to == "" {
		return errors.New("-to is required")
	}
	src := sources[0]
	if *session == "" {
		base := filepath.Base(src)
		*session = fmt.Sprintf("%s-%d", sanitizeName(base), time.Now().Unix())
	}
	if *parallel <= 0 {
		*parallel = 1
	}
	if *groupMB <= 0 {
		return errors.New("-group-mb must be > 0")
	}
	if *verify != "sha256" && *verify != "none" {
		return errors.New("-verify must be sha256 or none")
	}
	if *compress != "off" && *compress != "zstd" && *compress != "auto" {
		return errors.New("-compress must be off, zstd, or auto")
	}

	start := time.Now()
	scan, err := planSource(src, int64(*groupMB)*1024*1024)
	if err != nil {
		return err
	}
	fmt.Printf("planned session=%s files=%d dirs=%d bytes=%.2f MiB groups=%d group=%d MiB\n",
		*session, scan.TotalFiles, scan.TotalDirs, float64(scan.TotalBytes)/1024/1024, len(scan.Plans), *groupMB)

	client := &http.Client{Timeout: 10 * time.Minute}
	baseURL := "http://" + *to
	done, err := startRemote(client, baseURL, *token, StartRequest{
		Session:     *session,
		TotalFiles:  scan.TotalFiles,
		TotalDirs:   scan.TotalDirs,
		TotalGroups: len(scan.Plans),
		TotalBytes:  scan.TotalBytes,
		StartedAt:   time.Now().Format(time.RFC3339Nano),
	})
	if err != nil {
		return err
	}
	doneMap := map[int]bool{}
	for _, id := range done {
		doneMap[id] = true
	}

	var sentBytes atomic.Int64
	var payloadBytes atomic.Int64
	switch *mode {
	case "tcp":
		err = sendTCP(client, baseURL, *token, *session, scan.Plans, doneMap, *parallel, *compress, *verify, &sentBytes, &payloadBytes)
	case "udp-lab":
		dataTo := *udpTo
		if dataTo == "" {
			dataTo = *to
		}
		err = sendUDPLab(client, baseURL, dataTo, *token, *session, scan.Plans, doneMap, *parallel, *compress, *verify, *udpPayload, *rateMbps, &sentBytes, &payloadBytes)
	case "udp-fast":
		dataTo := *udpTo
		if dataTo == "" {
			dataTo = *to
		}
		err = sendUDPFastPush(client, baseURL, dataTo, *token, *session, scan.Plans, doneMap, *parallel, *compress, *verify, *udpPayload, *udpPorts, *rateMbps, &sentBytes, &payloadBytes)
	default:
		err = fmt.Errorf("unknown mode %q", *mode)
	}
	if err != nil {
		return err
	}
	if err := finishRemote(client, baseURL, *token, *session); err != nil {
		return err
	}
	elapsed := time.Since(start)
	fmt.Printf("done mode=%s elapsed=%s source=%.2fMiB payload=%.2fMiB effective=%.2fMiB/s wire=%.2fMiB/s\n",
		*mode,
		elapsed.Round(time.Millisecond),
		float64(sentBytes.Load())/1024/1024,
		float64(payloadBytes.Load())/1024/1024,
		float64(sentBytes.Load())/1024/1024/elapsed.Seconds(),
		float64(payloadBytes.Load())/1024/1024/elapsed.Seconds())
	return nil
}

func cmdPull(args []string) error {
	fs := flag.NewFlagSet("pull", flag.ExitOnError)
	from := fs.String("from", "", "serve endpoint host:port")
	udpFrom := fs.String("udp-from", "", "udp-fast data host:port; defaults to -from")
	dir := fs.String("dir", "recv-out", "destination directory")
	token := fs.String("token", defaultToken, "shared token")
	session := fs.String("session", "", "resume session id")
	mode := fs.String("mode", "tcp", "tcp or udp-fast")
	parallel := fs.Int("parallel", runtime.NumCPU(), "parallel pull workers")
	udpPayload := fs.Int("udp-payload", 1180, "udp-fast payload bytes per packet")
	udpPorts := fs.Int("udp-ports", 1, "number of sequential UDP data ports for udp-fast")
	rateMbps := fs.Float64("rate-mbps", 0, "udp-fast server-side send rate limit; 0 means unlimited")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *from == "" {
		return errors.New("-from is required")
	}
	if *mode != "tcp" && *mode != "udp-fast" {
		return errors.New("pull supports -mode tcp or udp-fast")
	}
	if *parallel <= 0 {
		*parallel = 1
	}
	if *session == "" {
		*session = fmt.Sprintf("pull-%d", time.Now().Unix())
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		return err
	}

	client := &http.Client{Timeout: 10 * time.Minute}
	baseURL := "http://" + *from
	start := time.Now()
	manifest, err := getManifest(client, baseURL, *token, *session)
	if err != nil {
		return err
	}
	receiver := &Server{
		dest:       *dir,
		token:      *token,
		sessions:   make(map[string]*SessionState),
		udpBundles: make(map[string]*UDPBundle),
	}
	st, err := receiver.getSession(*session)
	if err != nil {
		return err
	}
	_ = writeJSONFile(filepath.Join(st.Dir, "manifest.json"), manifest)
	doneMap := map[int]bool{}
	for id := range st.Done {
		doneMap[id] = true
	}

	fmt.Printf("pull session=%s source=%s files=%d dirs=%d bytes=%.2f MiB groups=%d done=%d\n",
		*session, manifest.Source, manifest.TotalFiles, manifest.TotalDirs, float64(manifest.TotalBytes)/1024/1024, manifest.TotalGroups, len(doneMap))

	var sourceBytes atomic.Int64
	var payloadBytes atomic.Int64
	switch *mode {
	case "tcp":
		if err := pullTCP(client, baseURL, *token, *session, manifest.TotalGroups, doneMap, *parallel, receiver, &sourceBytes, &payloadBytes); err != nil {
			return err
		}
	case "udp-fast":
		dataFrom := *udpFrom
		if dataFrom == "" {
			dataFrom = *from
		}
		if err := pullUDPFast(client, baseURL, dataFrom, *token, *session, manifest.TotalGroups, doneMap, *parallel, *udpPayload, *udpPorts, *rateMbps, receiver, &sourceBytes, &payloadBytes); err != nil {
			return err
		}
	}
	if err := finishRemote(client, baseURL, *token, *session); err != nil {
		return err
	}
	elapsed := time.Since(start)
	fmt.Printf("done mode=pull-%s elapsed=%s source=%.2fMiB payload=%.2fMiB effective=%.2fMiB/s wire=%.2fMiB/s\n",
		*mode,
		elapsed.Round(time.Millisecond),
		float64(sourceBytes.Load())/1024/1024,
		float64(payloadBytes.Load())/1024/1024,
		float64(sourceBytes.Load())/1024/1024/elapsed.Seconds(),
		float64(payloadBytes.Load())/1024/1024/elapsed.Seconds())
	return nil
}

func splitSendArgs(args []string) ([]string, []string, error) {
	valueFlags := map[string]bool{
		"-to": true, "--to": true,
		"-token": true, "--token": true,
		"-session": true, "--session": true,
		"-mode": true, "--mode": true,
		"-parallel": true, "--parallel": true,
		"-group-mb": true, "--group-mb": true,
		"-compress": true, "--compress": true,
		"-verify": true, "--verify": true,
		"-rate-mbps": true, "--rate-mbps": true,
		"-udp-payload": true, "--udp-payload": true,
		"-udp-to": true, "--udp-to": true,
		"-udp-ports": true, "--udp-ports": true,
	}
	return splitArgs(args, valueFlags)
}

func splitArgs(args []string, valueFlags map[string]bool) ([]string, []string, error) {
	var flagArgs []string
	var sources []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			sources = append(sources, args[i+1:]...)
			break
		}
		if strings.HasPrefix(a, "-") {
			flagArgs = append(flagArgs, a)
			if strings.Contains(a, "=") {
				continue
			}
			if valueFlags[a] {
				if i+1 >= len(args) {
					return nil, nil, fmt.Errorf("missing value for %s", a)
				}
				i++
				flagArgs = append(flagArgs, args[i])
			}
			continue
		}
		sources = append(sources, a)
	}
	return flagArgs, sources, nil
}

func expandUDPPortRange(base string, count int) ([]string, error) {
	if count <= 0 {
		return nil, errors.New("--udp-ports must be > 0")
	}
	if count > 256 {
		return nil, errors.New("--udp-ports must be <= 256")
	}
	host, portText, err := net.SplitHostPort(base)
	if err != nil {
		return nil, fmt.Errorf("invalid UDP address %q: %w", base, err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		return nil, fmt.Errorf("invalid UDP port %q: %w", portText, err)
	}
	if port <= 0 || port+count-1 > 65535 {
		return nil, fmt.Errorf("invalid UDP port range %d-%d", port, port+count-1)
	}
	addrs := make([]string, count)
	for i := 0; i < count; i++ {
		addrs[i] = net.JoinHostPort(host, strconv.Itoa(port+i))
	}
	return addrs, nil
}

func describePortRange(addrs []string) string {
	if len(addrs) == 0 {
		return ""
	}
	if len(addrs) == 1 {
		return addrs[0]
	}
	return addrs[0] + ".." + addrs[len(addrs)-1]
}

func getManifest(client *http.Client, baseURL, token, session string) (ManifestResponse, error) {
	var manifest ManifestResponse
	err := getJSON(client, baseURL+"/manifest?session="+urlQuery(session), token, &manifest)
	return manifest, err
}

func pullTCP(client *http.Client, baseURL, token, session string, totalGroups int, done map[int]bool, parallel int, receiver *Server, sourceBytes, payloadBytes *atomic.Int64) error {
	work := make(chan int)
	errCh := make(chan error, parallel)
	var wg sync.WaitGroup
	for i := 0; i < parallel; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for id := range work {
				meta, payload, err := fetchBundle(client, baseURL, token, session, id)
				if err != nil {
					errCh <- err
					return
				}
				if err := receiver.extractBundle(meta, payload); err != nil {
					errCh <- err
					return
				}
				sourceBytes.Add(meta.UncompressedSize)
				payloadBytes.Add(int64(len(payload)))
				fmt.Printf("pull group=%d entries=%d src=%.2fMiB payload=%.2fMiB comp=%s\n",
					meta.ID, len(meta.Entries), float64(meta.UncompressedSize)/1024/1024, float64(len(payload))/1024/1024, meta.Compression)
			}
		}(i)
	}
	for id := 0; id < totalGroups; id++ {
		if done[id] {
			continue
		}
		select {
		case err := <-errCh:
			close(work)
			wg.Wait()
			return err
		case work <- id:
		}
	}
	close(work)
	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

func fetchBundle(client *http.Client, baseURL, token, session string, id int) (BundleMeta, []byte, error) {
	url := baseURL + "/bundle?session=" + urlQuery(session) + "&id=" + strconv.Itoa(id)
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return BundleMeta{}, nil, err
	}
	req.Header.Set("X-Gpu-Ferry-Token", token)
	resp, err := client.Do(req)
	if err != nil {
		return BundleMeta{}, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return BundleMeta{}, nil, fmt.Errorf("GET /bundle id=%d status=%d %s", id, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return readFrame(resp.Body)
}

func planSource(src string, groupBytes int64) (ScanResult, error) {
	srcAbs, err := filepath.Abs(src)
	if err != nil {
		return ScanResult{}, err
	}
	info, err := os.Stat(srcAbs)
	if err != nil {
		return ScanResult{}, err
	}
	root := srcAbs
	if !info.IsDir() {
		root = filepath.Dir(srcAbs)
	}

	var dirs []PlannedEntry
	var files []PlannedEntry
	err = filepath.WalkDir(srcAbs, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == srcAbs && d.IsDir() {
			return nil
		}
		if d.IsDir() && d.Name() == ".gpu-ferry-state" {
			return filepath.SkipDir
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			dirs = append(dirs, PlannedEntry{
				AbsPath:       path,
				RelPath:       rel,
				IsDir:         true,
				Mode:          info.Mode(),
				ModTimeUnixNs: info.ModTime().UnixNano(),
			})
			return nil
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		files = append(files, PlannedEntry{
			AbsPath:       path,
			RelPath:       rel,
			Mode:          info.Mode(),
			ModTimeUnixNs: info.ModTime().UnixNano(),
			Size:          info.Size(),
			TotalSize:     info.Size(),
			Last:          true,
		})
		return nil
	})
	if err != nil {
		return ScanResult{}, err
	}
	sort.Slice(dirs, func(i, j int) bool { return dirs[i].RelPath < dirs[j].RelPath })
	sort.Slice(files, func(i, j int) bool { return files[i].RelPath < files[j].RelPath })

	var plans []BundlePlan
	nextID := 0
	var current BundlePlan
	flush := func() {
		if len(current.Entries) == 0 {
			return
		}
		current.ID = nextID
		nextID++
		plans = append(plans, current)
		current = BundlePlan{}
	}
	for _, d := range dirs {
		current.Entries = append(current.Entries, d)
	}
	for _, f := range files {
		if f.Size > groupBytes {
			flush()
			var off int64
			for off < f.Size {
				n := groupBytes
				if f.Size-off < n {
					n = f.Size - off
				}
				ch := f
				ch.Offset = off
				ch.Size = n
				ch.Last = off+n == f.Size
				plans = append(plans, BundlePlan{ID: nextID, Bytes: n, Entries: []PlannedEntry{ch}})
				nextID++
				off += n
			}
			continue
		}
		if current.Bytes > 0 && current.Bytes+f.Size > groupBytes {
			flush()
		}
		current.Bytes += f.Size
		current.Entries = append(current.Entries, f)
	}
	flush()

	var total int64
	for _, f := range files {
		total += f.TotalSize
	}
	return ScanResult{Plans: plans, TotalFiles: len(files), TotalDirs: len(dirs), TotalBytes: total}, nil
}

func sendTCP(client *http.Client, baseURL, token, session string, plans []BundlePlan, done map[int]bool, parallel int, compress, verify string, sentBytes, payloadBytes *atomic.Int64) error {
	work := make(chan BundlePlan)
	errCh := make(chan error, parallel)
	var wg sync.WaitGroup
	for i := 0; i < parallel; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
			if err != nil {
				errCh <- err
				return
			}
			defer enc.Close()
			for plan := range work {
				b, err := buildBundle(plan, session, compress, verify, enc)
				if err != nil {
					errCh <- err
					return
				}
				if err := postBundle(client, baseURL, token, b); err != nil {
					errCh <- err
					return
				}
				sentBytes.Add(b.Meta.UncompressedSize)
				payloadBytes.Add(int64(len(b.Payload)))
				fmt.Printf("tcp group=%d entries=%d src=%.2fMiB payload=%.2fMiB comp=%s\n",
					b.Meta.ID, len(b.Meta.Entries), float64(b.Meta.UncompressedSize)/1024/1024, float64(len(b.Payload))/1024/1024, b.Meta.Compression)
			}
		}(i)
	}
	for _, plan := range plans {
		if done[plan.ID] {
			continue
		}
		select {
		case err := <-errCh:
			close(work)
			wg.Wait()
			return err
		case work <- plan:
		}
	}
	close(work)
	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

func sendUDPLab(client *http.Client, baseURL, to, token, session string, plans []BundlePlan, done map[int]bool, parallel int, compress, verify string, udpPayload int, rateMbps float64, sentBytes, payloadBytes *atomic.Int64) error {
	if udpPayload <= 0 || udpPayload > 1400 {
		return errors.New("-udp-payload must be 1..1400")
	}
	host, port, err := net.SplitHostPort(to)
	if err != nil {
		return err
	}
	addr, err := net.ResolveUDPAddr("udp", net.JoinHostPort(host, port))
	if err != nil {
		return err
	}
	sessionHash := hashSession(session)
	if parallel <= 0 {
		parallel = 1
	}
	perWorkerRate := rateMbps
	if rateMbps > 0 && parallel > 1 {
		perWorkerRate = rateMbps / float64(parallel)
	}

	work := make(chan BundlePlan)
	errCh := make(chan error, parallel)
	var wg sync.WaitGroup
	for i := 0; i < parallel; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			conn, err := net.DialUDP("udp", nil, addr)
			if err != nil {
				errCh <- err
				return
			}
			defer conn.Close()
			enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
			if err != nil {
				errCh <- err
				return
			}
			defer enc.Close()
			for plan := range work {
				b, err := buildBundle(plan, session, compress, verify, enc)
				if err != nil {
					errCh <- err
					return
				}
				packetCount := (len(b.Payload) + udpPayload - 1) / udpPayload
				req := UDPStartRequest{
					Meta:          b.Meta,
					SessionHash:   sessionHash,
					PacketPayload: udpPayload,
					PacketCount:   packetCount,
				}
				if err := postJSON(client, baseURL+"/udp/start", token, req, nil); err != nil {
					errCh <- err
					return
				}
				if err := sendUDPPackets(conn, sessionHash, b.Meta.ID, b.Payload, udpPayload, perWorkerRate, nil); err != nil {
					errCh <- err
					return
				}
				for round := 0; round < 50; round++ {
					missing, err := getUDPMissing(client, baseURL, token, session, b.Meta.ID)
					if err != nil {
						errCh <- err
						return
					}
					if missing.Complete {
						break
					}
					fmt.Printf("udp group=%d repair round=%d missing=%d/%d\n", b.Meta.ID, round+1, len(missing.Missing), missing.Total)
					if err := sendUDPPackets(conn, sessionHash, b.Meta.ID, b.Payload, udpPayload, perWorkerRate, missing.Missing); err != nil {
						errCh <- err
						return
					}
					if round == 49 {
						errCh <- fmt.Errorf("udp group %d did not complete", b.Meta.ID)
						return
					}
				}
				if err := postJSON(client, baseURL+"/udp/commit?session="+urlQuery(session)+"&id="+strconv.Itoa(b.Meta.ID), token, nil, nil); err != nil {
					errCh <- err
					return
				}
				sentBytes.Add(b.Meta.UncompressedSize)
				payloadBytes.Add(int64(len(b.Payload)))
				fmt.Printf("udp group=%d packets=%d src=%.2fMiB payload=%.2fMiB comp=%s\n",
					b.Meta.ID, packetCount, float64(b.Meta.UncompressedSize)/1024/1024, float64(len(b.Payload))/1024/1024, b.Meta.Compression)
			}
		}(i)
	}
	for _, plan := range plans {
		if done[plan.ID] {
			continue
		}
		select {
		case err := <-errCh:
			close(work)
			wg.Wait()
			return err
		case work <- plan:
		}
	}
	close(work)
	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

func buildBundle(plan BundlePlan, session, compressMode, verify string, enc *zstd.Encoder) (BuiltBundle, error) {
	var raw bytes.Buffer
	entries := make([]FileEntry, 0, len(plan.Entries))
	for _, p := range plan.Entries {
		ent := FileEntry{
			Path:          filepath.ToSlash(p.RelPath),
			IsDir:         p.IsDir,
			Mode:          uint32(p.Mode.Perm()),
			ModTimeUnixNs: p.ModTimeUnixNs,
			Offset:        p.Offset,
			Size:          p.Size,
			TotalSize:     p.TotalSize,
			Last:          p.Last,
		}
		if p.IsDir {
			entries = append(entries, ent)
			continue
		}
		ent.PayloadOffset = int64(raw.Len())
		f, err := os.Open(p.AbsPath)
		if err != nil {
			return BuiltBundle{}, err
		}
		if p.Offset > 0 {
			if _, err := f.Seek(p.Offset, io.SeekStart); err != nil {
				_ = f.Close()
				return BuiltBundle{}, err
			}
		}
		var h hashWriter
		var w io.Writer = &raw
		if verify == "sha256" {
			h.h = sha256.New()
			w = io.MultiWriter(&raw, &h)
		}
		_, err = io.CopyN(w, f, p.Size)
		closeErr := f.Close()
		if err != nil && !errors.Is(err, io.EOF) {
			return BuiltBundle{}, err
		}
		if closeErr != nil {
			return BuiltBundle{}, closeErr
		}
		if h.h != nil {
			ent.SHA256 = h.SumHex()
		}
		entries = append(entries, ent)
	}

	uncompressed := raw.Bytes()
	payload := uncompressed
	compression := "none"
	shouldTry := compressMode == "zstd" || (compressMode == "auto" && planLooksCompressible(plan))
	if shouldTry && len(uncompressed) > 0 {
		compressed := enc.EncodeAll(uncompressed, nil)
		if compressMode == "zstd" || len(compressed) < int(float64(len(uncompressed))*0.98) {
			payload = compressed
			compression = "zstd"
		}
	}
	meta := BundleMeta{
		Session:          session,
		ID:               plan.ID,
		Compression:      compression,
		UncompressedSize: int64(len(uncompressed)),
		PayloadSize:      int64(len(payload)),
		Entries:          entries,
	}
	return BuiltBundle{Meta: meta, Payload: payload}, nil
}

type hashWriter struct {
	h hash.Hash
}

func (h *hashWriter) Write(p []byte) (int, error) {
	return h.h.Write(p)
}

func (h *hashWriter) SumHex() string {
	return hex.EncodeToString(h.h.Sum(nil))
}

func planLooksCompressible(plan BundlePlan) bool {
	for _, ent := range plan.Entries {
		if ent.IsDir {
			continue
		}
		if isCompressedExt(ent.RelPath) {
			continue
		}
		return true
	}
	return false
}

func isCompressedExt(path string) bool {
	ext := strings.ToLower(filepath.Ext(path))
	switch ext {
	case ".zip", ".gz", ".tgz", ".zst", ".7z", ".xz", ".bz2", ".rar", ".jpg", ".jpeg", ".png", ".webp", ".mp4", ".mkv", ".avi", ".pt", ".safetensors", ".npz":
		return true
	default:
		return false
	}
}

func postBundle(client *http.Client, baseURL, token string, b BuiltBundle) error {
	body, err := writeFrame(b.Meta, b.Payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+"/bundle", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("X-Gpu-Ferry-Token", token)
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("POST /bundle status=%d %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

func writeFrame(meta BundleMeta, payload []byte) ([]byte, error) {
	j, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	buf.WriteString(frameMagic)
	if err := binary.Write(&buf, binary.BigEndian, uint32(len(j))); err != nil {
		return nil, err
	}
	buf.Write(j)
	buf.Write(payload)
	return buf.Bytes(), nil
}

func readFrame(r io.Reader) (BundleMeta, []byte, error) {
	var magic [4]byte
	if _, err := io.ReadFull(r, magic[:]); err != nil {
		return BundleMeta{}, nil, err
	}
	if string(magic[:]) != frameMagic {
		return BundleMeta{}, nil, errors.New("bad frame magic")
	}
	var n uint32
	if err := binary.Read(r, binary.BigEndian, &n); err != nil {
		return BundleMeta{}, nil, err
	}
	if n > 64*1024*1024 {
		return BundleMeta{}, nil, errors.New("metadata too large")
	}
	j := make([]byte, n)
	if _, err := io.ReadFull(r, j); err != nil {
		return BundleMeta{}, nil, err
	}
	var meta BundleMeta
	if err := json.Unmarshal(j, &meta); err != nil {
		return BundleMeta{}, nil, err
	}
	payload, err := io.ReadAll(r)
	if err != nil {
		return BundleMeta{}, nil, err
	}
	if int64(len(payload)) != meta.PayloadSize {
		return BundleMeta{}, nil, fmt.Errorf("payload size mismatch got=%d want=%d", len(payload), meta.PayloadSize)
	}
	return meta, payload, nil
}

func startRemote(client *http.Client, baseURL, token string, req StartRequest) ([]int, error) {
	var resp StartResponse
	if err := postJSON(client, baseURL+"/start", token, req, &resp); err != nil {
		return nil, err
	}
	return resp.Done, nil
}

func finishRemote(client *http.Client, baseURL, token, session string) error {
	return postJSON(client, baseURL+"/finish", token, FinishRequest{Session: session}, nil)
}

func postJSON(client *http.Client, url, token string, in any, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	} else {
		body = bytes.NewReader(nil)
	}
	req, err := http.NewRequest(http.MethodPost, url, body)
	if err != nil {
		return err
	}
	req.Header.Set("X-Gpu-Ferry-Token", token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("POST %s status=%d %s", url, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

func getJSON(client *http.Client, url, token string, out any) error {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-Gpu-Ferry-Token", token)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("GET %s status=%d %s", url, resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONFile(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

func doneList(done map[int]bool) []int {
	out := make([]int, 0, len(done))
	for id := range done {
		out = append(out, id)
	}
	sort.Ints(out)
	return out
}

func cleanRelPath(p string) (string, error) {
	p = filepath.Clean(filepath.FromSlash(p))
	if p == "." || p == "" || filepath.IsAbs(p) || strings.HasPrefix(p, ".."+string(filepath.Separator)) || p == ".." {
		return "", fmt.Errorf("unsafe path %q", p)
	}
	return p, nil
}

func safeSession(s string) string {
	return sanitizeName(s)
}

func sanitizeName(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	if b.Len() == 0 {
		return "session"
	}
	return b.String()
}

func (s *Server) serveUDP(listen string) error {
	pc, err := net.ListenPacket("udp", listen)
	if err != nil {
		return err
	}
	defer pc.Close()
	buf := make([]byte, 65535)
	for {
		n, _, err := pc.ReadFrom(buf)
		if err != nil {
			return err
		}
		if n >= udpFastHeaderBytes && string(buf[:4]) == udpFastMagic {
			s.handleUDPFastDataPacket(buf[:n])
			continue
		}
		if n < udpHeaderBytes {
			continue
		}
		if string(buf[:4]) != udpMagic {
			continue
		}
		sessionHash := binary.BigEndian.Uint64(buf[4:12])
		bundleID := int(binary.BigEndian.Uint32(buf[12:16]))
		index := int(binary.BigEndian.Uint32(buf[16:20]))
		count := int(binary.BigEndian.Uint32(buf[20:24]))
		dataLen := int(binary.BigEndian.Uint16(buf[24:26]))
		if udpHeaderBytes+dataLen > n {
			continue
		}
		key := udpKey(sessionHash, bundleID)
		s.udpMu.Lock()
		ub := s.udpBundles[key]
		s.udpMu.Unlock()
		if ub == nil || ub.packetCount != count || index < 0 || index >= ub.packetCount {
			continue
		}
		ub.mu.Lock()
		if !ub.received[index] {
			start := index * ub.packetPayload
			end := start + dataLen
			if end <= len(ub.data) {
				copy(ub.data[start:end], buf[udpHeaderBytes:udpHeaderBytes+dataLen])
				ub.received[index] = true
				ub.receivedCount++
			}
		}
		ub.mu.Unlock()
	}
}

func (s *Server) handleUDPStart(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	var req UDPStartRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Meta.Session == "" || req.PacketPayload <= 0 || req.PacketCount <= 0 || req.Meta.PayloadSize < 0 {
		http.Error(w, "invalid udp start", http.StatusBadRequest)
		return
	}
	if req.SessionHash != hashSession(req.Meta.Session) {
		http.Error(w, "bad session hash", http.StatusBadRequest)
		return
	}
	key := udpKey(req.SessionHash, req.Meta.ID)
	ub := &UDPBundle{
		meta:          req.Meta,
		sessionHash:   req.SessionHash,
		packetPayload: req.PacketPayload,
		packetCount:   req.PacketCount,
		data:          make([]byte, req.Meta.PayloadSize),
		received:      make([]bool, req.PacketCount),
	}
	s.udpMu.Lock()
	s.udpBundles[key] = ub
	s.udpMu.Unlock()
	writeJSON(w, map[string]any{"ok": true})
}

func (s *Server) handleUDPMissing(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	session := r.URL.Query().Get("session")
	id, _ := strconv.Atoi(r.URL.Query().Get("id"))
	key := udpKey(hashSession(session), id)
	s.udpMu.Lock()
	ub := s.udpBundles[key]
	s.udpMu.Unlock()
	if ub == nil {
		http.Error(w, "unknown udp bundle", http.StatusNotFound)
		return
	}
	ub.mu.Lock()
	missing := make([]int, 0)
	for i, ok := range ub.received {
		if !ok {
			missing = append(missing, i)
		}
	}
	resp := UDPMissingResponse{
		Complete: len(missing) == 0,
		Missing:  missing,
		Received: ub.receivedCount,
		Total:    ub.packetCount,
	}
	ub.mu.Unlock()
	writeJSON(w, resp)
}

func (s *Server) handleUDPCommit(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	session := r.URL.Query().Get("session")
	id, _ := strconv.Atoi(r.URL.Query().Get("id"))
	key := udpKey(hashSession(session), id)
	s.udpMu.Lock()
	ub := s.udpBundles[key]
	s.udpMu.Unlock()
	if ub == nil {
		http.Error(w, "unknown udp bundle", http.StatusNotFound)
		return
	}
	ub.mu.Lock()
	complete := ub.receivedCount == ub.packetCount
	ub.mu.Unlock()
	if !complete {
		http.Error(w, "udp bundle incomplete", http.StatusConflict)
		return
	}
	if err := s.extractBundle(ub.meta, ub.data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.udpMu.Lock()
	delete(s.udpBundles, key)
	s.udpMu.Unlock()
	writeJSON(w, map[string]any{"ok": true})
}

func sendUDPPackets(conn *net.UDPConn, sessionHash uint64, bundleID int, payload []byte, packetPayload int, rateMbps float64, only []int) error {
	packetCount := (len(payload) + packetPayload - 1) / packetPayload
	indexes := only
	if indexes == nil {
		indexes = make([]int, packetCount)
		for i := range indexes {
			indexes[i] = i
		}
	}
	var bytesPerSec float64
	if rateMbps > 0 {
		bytesPerSec = rateMbps * 1000 * 1000 / 8
	}
	startTime := time.Now()
	var pacedBytes int
	var sentPackets int
	buf := make([]byte, udpHeaderBytes+packetPayload)
	copy(buf[:4], udpMagic)
	binary.BigEndian.PutUint64(buf[4:12], sessionHash)
	binary.BigEndian.PutUint32(buf[12:16], uint32(bundleID))
	binary.BigEndian.PutUint32(buf[20:24], uint32(packetCount))
	for _, idx := range indexes {
		if idx < 0 || idx >= packetCount {
			continue
		}
		start := idx * packetPayload
		end := start + packetPayload
		if end > len(payload) {
			end = len(payload)
		}
		n := end - start
		binary.BigEndian.PutUint32(buf[16:20], uint32(idx))
		binary.BigEndian.PutUint16(buf[24:26], uint16(n))
		copy(buf[udpHeaderBytes:udpHeaderBytes+n], payload[start:end])
		if _, err := conn.Write(buf[:udpHeaderBytes+n]); err != nil {
			return err
		}
		if bytesPerSec > 0 {
			pacedBytes += udpHeaderBytes + n
			sentPackets++
			if sentPackets%64 == 0 {
				target := startTime.Add(time.Duration(float64(pacedBytes) / bytesPerSec * float64(time.Second)))
				if sleep := time.Until(target); sleep > 0 {
					time.Sleep(sleep)
				}
			}
		}
	}
	return nil
}

func getUDPMissing(client *http.Client, baseURL, token, session string, id int) (UDPMissingResponse, error) {
	url := baseURL + "/udp/missing?session=" + urlQuery(session) + "&id=" + strconv.Itoa(id)
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return UDPMissingResponse{}, err
	}
	req.Header.Set("X-Gpu-Ferry-Token", token)
	resp, err := client.Do(req)
	if err != nil {
		return UDPMissingResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return UDPMissingResponse{}, fmt.Errorf("GET /udp/missing status=%d %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	var out UDPMissingResponse
	err = json.NewDecoder(resp.Body).Decode(&out)
	return out, err
}

func hashSession(session string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(session))
	return h.Sum64()
}

func udpKey(sessionHash uint64, bundleID int) string {
	return fmt.Sprintf("%016x:%d", sessionHash, bundleID)
}

func urlQuery(s string) string {
	r := strings.NewReplacer("%", "%25", " ", "%20", "&", "%26", "?", "%3F", "=", "%3D", "#", "%23", "+", "%2B", "/", "%2F")
	return r.Replace(s)
}
