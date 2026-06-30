package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type RelayServer struct {
	spool     string
	token     string
	once      bool
	doneCh    chan struct{}
	closeOnce sync.Once

	mu       sync.Mutex
	sessions map[string]*RelaySession
}

type RelaySession struct {
	Session     string
	Dir         string
	Started     bool
	Start       StartRequest
	Done        map[int]bool
	Meta        map[int]BundleMeta
	FinishCount int
}

func cmdRelay(args []string) error {
	fs := flag.NewFlagSet("relay", flag.ExitOnError)
	listen := fs.String("listen", ":4433", "TCP/HTTP listen address")
	spool := fs.String("spool", "gpu-ferry-relay-spool", "relay spool directory")
	token := fs.String("token", defaultToken, "shared token")
	once := fs.Bool("once", false, "exit after sender and puller both call /finish")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := os.MkdirAll(*spool, 0o755); err != nil {
		return err
	}
	absSpool, err := filepath.Abs(*spool)
	if err != nil {
		return err
	}
	s := &RelayServer{
		spool:    absSpool,
		token:    *token,
		once:     *once,
		doneCh:   make(chan struct{}),
		sessions: make(map[string]*RelaySession),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/start", s.handleRelayStart)
	mux.HandleFunc("/status", s.handleRelayStatus)
	mux.HandleFunc("/manifest", s.handleRelayManifest)
	mux.HandleFunc("/bundle", s.handleRelayBundle)
	mux.HandleFunc("/finish", s.handleRelayFinish)
	mux.HandleFunc("/relay/status", s.handleRelayDebugStatus)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok\n")) })

	httpServer := &http.Server{Addr: *listen, Handler: mux}
	errCh := make(chan error, 1)
	go func() {
		log.Printf("gpu-ferry relay tcp=%s spool=%s", *listen, absSpool)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	if *once {
		select {
		case err := <-errCh:
			return err
		case <-s.doneCh:
			return httpServer.Close()
		}
	}
	return <-errCh
}

func (s *RelayServer) authorized(w http.ResponseWriter, r *http.Request) bool {
	if s.token == "" {
		return true
	}
	if r.Header.Get("X-Gpu-Ferry-Token") == s.token {
		return true
	}
	http.Error(w, "unauthorized", http.StatusUnauthorized)
	return false
}

func (s *RelayServer) handleRelayStart(w http.ResponseWriter, r *http.Request) {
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
	if req.TotalGroups < 0 || req.TotalFiles < 0 || req.TotalDirs < 0 || req.TotalBytes < 0 {
		http.Error(w, "invalid start request", http.StatusBadRequest)
		return
	}
	if req.StartedAt == "" {
		req.StartedAt = time.Now().Format(time.RFC3339Nano)
	}

	s.mu.Lock()
	st, err := s.getSessionLocked(req.Session)
	if err != nil {
		s.mu.Unlock()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if st.Started && st.Start.TotalGroups != 0 && st.Start.TotalGroups != req.TotalGroups {
		s.mu.Unlock()
		http.Error(w, "session already exists with different group count", http.StatusConflict)
		return
	}
	st.Started = true
	st.Start = req
	done := doneList(st.Done)
	dir := st.Dir
	s.mu.Unlock()

	if err := writeJSONFile(filepath.Join(dir, "session.json"), req); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, StartResponse{Session: req.Session, Done: done})
}

func (s *RelayServer) handleRelayStatus(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	session := r.URL.Query().Get("session")
	if session == "" {
		http.Error(w, "missing session", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	st, err := s.getSessionLocked(session)
	if err != nil {
		s.mu.Unlock()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	resp := StatusResponse{Session: session, Done: doneList(st.Done)}
	s.mu.Unlock()
	writeJSON(w, resp)
}

func (s *RelayServer) handleRelayManifest(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	session := r.URL.Query().Get("session")
	if session == "" {
		http.Error(w, "missing session", http.StatusBadRequest)
		return
	}
	st, ok, err := s.waitForStarted(r, session)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !ok {
		return
	}
	writeJSON(w, ManifestResponse{
		Session:     session,
		Source:      "relay:" + session,
		TotalFiles:  st.Start.TotalFiles,
		TotalDirs:   st.Start.TotalDirs,
		TotalGroups: st.Start.TotalGroups,
		TotalBytes:  st.Start.TotalBytes,
		GroupBytes:  0,
		Compress:    "relay",
		Verify:      "relay",
		StartedAt:   st.Start.StartedAt,
	})
}

func (s *RelayServer) handleRelayBundle(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		s.handleRelayBundlePost(w, r)
	case http.MethodGet:
		s.handleRelayBundleGet(w, r)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *RelayServer) handleRelayBundlePost(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	meta, payload, err := readFrame(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if meta.Session == "" || meta.ID < 0 {
		http.Error(w, "invalid bundle metadata", http.StatusBadRequest)
		return
	}

	frame, err := writeFrame(meta, payload)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	s.mu.Lock()
	st, err := s.getSessionLocked(meta.Session)
	if err != nil {
		s.mu.Unlock()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if st.Started && meta.ID >= st.Start.TotalGroups {
		s.mu.Unlock()
		http.Error(w, "bundle id outside session range", http.StatusBadRequest)
		return
	}
	if st.Done[meta.ID] {
		s.mu.Unlock()
		writeJSON(w, map[string]any{"ok": true, "id": meta.ID, "duplicate": true})
		return
	}
	dir := st.Dir
	s.mu.Unlock()

	if err := writeRelayBundleFiles(dir, meta, frame); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	s.mu.Lock()
	st, err = s.getSessionLocked(meta.Session)
	if err != nil {
		s.mu.Unlock()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	st.Done[meta.ID] = true
	st.Meta[meta.ID] = meta
	doneCount := len(st.Done)
	totalGroups := st.Start.TotalGroups
	s.mu.Unlock()

	fmt.Printf("relay recv group=%d entries=%d payload=%.2fMiB done=%d/%d comp=%s\n",
		meta.ID, len(meta.Entries), float64(len(payload))/1024/1024, doneCount, totalGroups, meta.Compression)
	writeJSON(w, map[string]any{"ok": true, "id": meta.ID})
}

func (s *RelayServer) handleRelayBundleGet(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	session := r.URL.Query().Get("session")
	if session == "" {
		http.Error(w, "missing session", http.StatusBadRequest)
		return
	}
	id, err := strconv.Atoi(r.URL.Query().Get("id"))
	if err != nil || id < 0 {
		http.Error(w, "invalid id", http.StatusBadRequest)
		return
	}

	path, ok, err := s.waitForBundle(r, session, id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !ok {
		return
	}

	f, err := os.Open(path)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))
	_, _ = io.Copy(w, f)
}

func (s *RelayServer) handleRelayFinish(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	var req FinishRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Session == "" {
		http.Error(w, "missing session", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	st, err := s.getSessionLocked(req.Session)
	if err != nil {
		s.mu.Unlock()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	st.FinishCount++
	done := len(st.Done)
	total := st.Start.TotalGroups
	finishCount := st.FinishCount
	s.mu.Unlock()

	writeJSON(w, map[string]any{"ok": true, "session": req.Session, "done": done, "total": total, "finish_count": finishCount})
	if s.once && finishCount >= 2 {
		s.closeOnce.Do(func() { close(s.doneCh) })
	}
}

func (s *RelayServer) handleRelayDebugStatus(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	type relayStatus struct {
		Session     string `json:"session"`
		Started     bool   `json:"started"`
		Done        int    `json:"done"`
		TotalGroups int    `json:"total_groups"`
		FinishCount int    `json:"finish_count"`
	}
	out := make([]relayStatus, 0, len(s.sessions))
	for _, st := range s.sessions {
		out = append(out, relayStatus{
			Session:     st.Session,
			Started:     st.Started,
			Done:        len(st.Done),
			TotalGroups: st.Start.TotalGroups,
			FinishCount: st.FinishCount,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Session < out[j].Session })
	writeJSON(w, out)
}

func (s *RelayServer) waitForStarted(r *http.Request, session string) (*RelaySession, bool, error) {
	for {
		s.mu.Lock()
		st, err := s.getSessionLocked(session)
		if err != nil {
			s.mu.Unlock()
			return nil, false, err
		}
		if st.Started {
			out := *st
			s.mu.Unlock()
			return &out, true, nil
		}
		s.mu.Unlock()

		select {
		case <-r.Context().Done():
			return nil, false, nil
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (s *RelayServer) waitForBundle(r *http.Request, session string, id int) (string, bool, error) {
	for {
		s.mu.Lock()
		st, err := s.getSessionLocked(session)
		if err != nil {
			s.mu.Unlock()
			return "", false, err
		}
		if st.Started && id >= st.Start.TotalGroups {
			s.mu.Unlock()
			return "", false, fmt.Errorf("bundle id %d outside session range 0..%d", id, st.Start.TotalGroups-1)
		}
		if st.Done[id] {
			path := relayBundlePath(st.Dir, id)
			s.mu.Unlock()
			return path, true, nil
		}
		if st.FinishCount > 0 && st.Started && len(st.Done) >= st.Start.TotalGroups {
			s.mu.Unlock()
			return "", false, fmt.Errorf("bundle %d is not available after session finished", id)
		}
		s.mu.Unlock()

		select {
		case <-r.Context().Done():
			return "", false, nil
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (s *RelayServer) getSessionLocked(session string) (*RelaySession, error) {
	if st := s.sessions[session]; st != nil {
		return st, nil
	}
	dir := filepath.Join(s.spool, safeSession(session))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	st := &RelaySession{
		Session: session,
		Dir:     dir,
		Done:    make(map[int]bool),
		Meta:    make(map[int]BundleMeta),
	}
	if b, err := os.ReadFile(filepath.Join(dir, "session.json")); err == nil {
		if err := json.Unmarshal(b, &st.Start); err == nil && st.Start.Session != "" {
			st.Started = true
		}
	}
	entries, _ := os.ReadDir(dir)
	for _, ent := range entries {
		name := ent.Name()
		if !strings.HasPrefix(name, "meta-") || !strings.HasSuffix(name, ".json") {
			continue
		}
		idText := strings.TrimSuffix(strings.TrimPrefix(name, "meta-"), ".json")
		id, err := strconv.Atoi(idText)
		if err != nil {
			continue
		}
		if _, err := os.Stat(relayBundlePath(dir, id)); err != nil {
			continue
		}
		var meta BundleMeta
		if b, err := os.ReadFile(filepath.Join(dir, name)); err == nil && json.Unmarshal(b, &meta) == nil {
			st.Done[id] = true
			st.Meta[id] = meta
		}
	}
	s.sessions[session] = st
	return st, nil
}

func writeRelayBundleFiles(dir string, meta BundleMeta, frame []byte) error {
	frameTmp, err := os.CreateTemp(dir, fmt.Sprintf(".bundle-%06d-*.tmp", meta.ID))
	if err != nil {
		return err
	}
	tmpName := frameTmp.Name()
	_, writeErr := frameTmp.Write(frame)
	closeErr := frameTmp.Close()
	if writeErr != nil {
		_ = os.Remove(tmpName)
		return writeErr
	}
	if closeErr != nil {
		_ = os.Remove(tmpName)
		return closeErr
	}
	if err := os.Rename(tmpName, relayBundlePath(dir, meta.ID)); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := writeJSONFile(relayMetaPath(dir, meta.ID), meta); err != nil {
		return err
	}
	return nil
}

func relayBundlePath(dir string, id int) string {
	return filepath.Join(dir, fmt.Sprintf("bundle-%06d.frame", id))
}

func relayMetaPath(dir string, id int) string {
	return filepath.Join(dir, fmt.Sprintf("meta-%06d.json", id))
}
