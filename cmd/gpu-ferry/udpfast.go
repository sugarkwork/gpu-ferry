package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
)

const (
	udpFastMagic       = "FSF1"
	udpFastHeaderBytes = 32
	udpFastKindData    = 1
	udpFastKindHello   = 2
)

type UDPFastRecvBundle struct {
	meta          BundleMeta
	sessionHash   uint64
	packetPayload int
	packetCount   int
	data          []byte
	received      []bool
	receivedCount int
	mu            sync.Mutex
}

type UDPFastSendBundle struct {
	meta          BundleMeta
	sessionHash   uint64
	packetPayload int
	packetCount   int
	payload       []byte
	remote        net.Addr
	pc            net.PacketConn
	started       bool
	sending       bool
	rateMbps      float64
	mu            sync.Mutex
}

type UDPFastPullStartRequest struct {
	Session       string  `json:"session"`
	ID            int     `json:"id"`
	PacketPayload int     `json:"packet_payload"`
	RateMbps      float64 `json:"rate_mbps"`
}

type UDPFastPullStartResponse struct {
	Meta          BundleMeta `json:"meta"`
	SessionHash   uint64     `json:"session_hash"`
	PacketPayload int        `json:"packet_payload"`
	PacketCount   int        `json:"packet_count"`
}

type UDPFastPullRepairRequest struct {
	Session  string  `json:"session"`
	ID       int     `json:"id"`
	Missing  []int   `json:"missing"`
	RateMbps float64 `json:"rate_mbps"`
}

func setUDPBuffers(c any) {
	if uc, ok := c.(*net.UDPConn); ok {
		_ = uc.SetReadBuffer(8 * 1024 * 1024)
		_ = uc.SetWriteBuffer(8 * 1024 * 1024)
	}
}

func udpFastKey(sessionHash uint64, bundleID int) string {
	return fmt.Sprintf("fast:%016x:%d", sessionHash, bundleID)
}

func writeUDPFastHeader(buf []byte, kind byte, sessionHash uint64, bundleID, index, count int, dataLen int) {
	copy(buf[:4], udpFastMagic)
	buf[4] = kind
	buf[5] = 0
	binary.BigEndian.PutUint16(buf[6:8], uint16(udpFastHeaderBytes))
	binary.BigEndian.PutUint64(buf[8:16], sessionHash)
	binary.BigEndian.PutUint32(buf[16:20], uint32(bundleID))
	binary.BigEndian.PutUint32(buf[20:24], uint32(index))
	binary.BigEndian.PutUint32(buf[24:28], uint32(count))
	binary.BigEndian.PutUint16(buf[28:30], uint16(dataLen))
	binary.BigEndian.PutUint16(buf[30:32], 0)
}

func parseUDPFastPacket(buf []byte) (kind byte, sessionHash uint64, bundleID, index, count, dataLen int, ok bool) {
	if len(buf) < udpFastHeaderBytes || string(buf[:4]) != udpFastMagic {
		return 0, 0, 0, 0, 0, 0, false
	}
	headerLen := int(binary.BigEndian.Uint16(buf[6:8]))
	if headerLen != udpFastHeaderBytes {
		return 0, 0, 0, 0, 0, 0, false
	}
	kind = buf[4]
	sessionHash = binary.BigEndian.Uint64(buf[8:16])
	bundleID = int(binary.BigEndian.Uint32(buf[16:20]))
	index = int(binary.BigEndian.Uint32(buf[20:24]))
	count = int(binary.BigEndian.Uint32(buf[24:28]))
	dataLen = int(binary.BigEndian.Uint16(buf[28:30]))
	if udpFastHeaderBytes+dataLen > len(buf) {
		return 0, 0, 0, 0, 0, 0, false
	}
	return kind, sessionHash, bundleID, index, count, dataLen, true
}

func newUDPFastRecvBundle(meta BundleMeta, sessionHash uint64, packetPayload, packetCount int) *UDPFastRecvBundle {
	return &UDPFastRecvBundle{
		meta:          meta,
		sessionHash:   sessionHash,
		packetPayload: packetPayload,
		packetCount:   packetCount,
		data:          make([]byte, meta.PayloadSize),
		received:      make([]bool, packetCount),
	}
}

func (b *UDPFastRecvBundle) store(index, count int, chunk []byte) {
	if count != b.packetCount || index < 0 || index >= b.packetCount {
		return
	}
	start := index * b.packetPayload
	end := start + len(chunk)
	if end > len(b.data) {
		return
	}
	b.mu.Lock()
	if !b.received[index] {
		copy(b.data[start:end], chunk)
		b.received[index] = true
		b.receivedCount++
	}
	b.mu.Unlock()
}

func (b *UDPFastRecvBundle) missing() UDPMissingResponse {
	b.mu.Lock()
	defer b.mu.Unlock()
	missing := make([]int, 0)
	for i, ok := range b.received {
		if !ok {
			missing = append(missing, i)
		}
	}
	return UDPMissingResponse{
		Complete: len(missing) == 0,
		Missing:  missing,
		Received: b.receivedCount,
		Total:    b.packetCount,
	}
}

func (b *UDPFastRecvBundle) complete() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.receivedCount == b.packetCount
}

func (s *Server) handleUDPFastDataPacket(buf []byte) {
	kind, sessionHash, bundleID, index, count, dataLen, ok := parseUDPFastPacket(buf)
	if !ok || kind != udpFastKindData {
		return
	}
	key := udpFastKey(sessionHash, bundleID)
	s.udpFastMu.Lock()
	ub := s.udpFastBundles[key]
	s.udpFastMu.Unlock()
	if ub == nil {
		return
	}
	ub.store(index, count, buf[udpFastHeaderBytes:udpFastHeaderBytes+dataLen])
}

func (s *Server) handleUDPFastStart(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	var req UDPStartRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Meta.Session == "" || req.PacketPayload <= 0 || req.PacketCount <= 0 || req.Meta.PayloadSize < 0 {
		http.Error(w, "invalid udp-fast start", http.StatusBadRequest)
		return
	}
	if req.SessionHash != hashSession(req.Meta.Session) {
		http.Error(w, "bad session hash", http.StatusBadRequest)
		return
	}
	key := udpFastKey(req.SessionHash, req.Meta.ID)
	s.udpFastMu.Lock()
	s.udpFastBundles[key] = newUDPFastRecvBundle(req.Meta, req.SessionHash, req.PacketPayload, req.PacketCount)
	s.udpFastMu.Unlock()
	writeJSON(w, map[string]any{"ok": true})
}

func (s *Server) handleUDPFastMissing(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	session := r.URL.Query().Get("session")
	id, _ := strconv.Atoi(r.URL.Query().Get("id"))
	key := udpFastKey(hashSession(session), id)
	s.udpFastMu.Lock()
	ub := s.udpFastBundles[key]
	s.udpFastMu.Unlock()
	if ub == nil {
		http.Error(w, "unknown udp-fast bundle", http.StatusNotFound)
		return
	}
	writeJSON(w, ub.missing())
}

func (s *Server) handleUDPFastCommit(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	session := r.URL.Query().Get("session")
	id, _ := strconv.Atoi(r.URL.Query().Get("id"))
	key := udpFastKey(hashSession(session), id)
	s.udpFastMu.Lock()
	ub := s.udpFastBundles[key]
	s.udpFastMu.Unlock()
	if ub == nil {
		http.Error(w, "unknown udp-fast bundle", http.StatusNotFound)
		return
	}
	if !ub.complete() {
		http.Error(w, "udp-fast bundle incomplete", http.StatusConflict)
		return
	}
	if err := s.extractBundle(ub.meta, ub.data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.udpFastMu.Lock()
	delete(s.udpFastBundles, key)
	s.udpFastMu.Unlock()
	writeJSON(w, map[string]any{"ok": true})
}

func sendUDPFastPush(client *http.Client, baseURL, to, token, session string, plans []BundlePlan, done map[int]bool, parallel int, compress, verify string, udpPayload, udpPorts int, rateMbps float64, sentBytes, payloadBytes *atomic.Int64) error {
	if udpPayload <= 0 || udpPayload > 1400 {
		return errors.New("-udp-payload must be 1..1400")
	}
	toAddrs, err := resolveUDPPortRange(to, udpPorts)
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
			conns := make(map[int]*net.UDPConn)
			defer func() {
				for _, conn := range conns {
					_ = conn.Close()
				}
			}()
			enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
			if err != nil {
				errCh <- err
				return
			}
			defer enc.Close()
			for plan := range work {
				portIndex := plan.ID % len(toAddrs)
				conn := conns[portIndex]
				if conn == nil {
					conn, err = net.DialUDP("udp", nil, toAddrs[portIndex])
					if err != nil {
						errCh <- err
						return
					}
					setUDPBuffers(conn)
					conns[portIndex] = conn
				}
				b, err := buildBundle(plan, session, compress, verify, enc)
				if err != nil {
					errCh <- err
					return
				}
				packetCount := (len(b.Payload) + udpPayload - 1) / udpPayload
				req := UDPStartRequest{Meta: b.Meta, SessionHash: sessionHash, PacketPayload: udpPayload, PacketCount: packetCount}
				if err := postJSON(client, baseURL+"/udpfast/start", token, req, nil); err != nil {
					errCh <- err
					return
				}
				if err := sendUDPFastPacketsConn(conn, sessionHash, b.Meta.ID, b.Payload, udpPayload, perWorkerRate, nil); err != nil {
					errCh <- err
					return
				}
				repairPackets := 0
				for round := 0; round < 80; round++ {
					missing, err := getUDPFastMissing(client, baseURL, token, session, b.Meta.ID)
					if err != nil {
						errCh <- err
						return
					}
					if missing.Complete {
						break
					}
					repairPackets += len(missing.Missing)
					fmt.Printf("udp-fast group=%d repair round=%d missing=%d/%d\n", b.Meta.ID, round+1, len(missing.Missing), missing.Total)
					if err := sendUDPFastPacketsConn(conn, sessionHash, b.Meta.ID, b.Payload, udpPayload, perWorkerRate, missing.Missing); err != nil {
						errCh <- err
						return
					}
					if round == 79 {
						errCh <- fmt.Errorf("udp-fast group %d did not complete", b.Meta.ID)
						return
					}
				}
				if err := postJSON(client, baseURL+"/udpfast/commit?session="+urlQuery(session)+"&id="+strconv.Itoa(b.Meta.ID), token, nil, nil); err != nil {
					errCh <- err
					return
				}
				sentBytes.Add(b.Meta.UncompressedSize)
				payloadBytes.Add(int64(len(b.Payload)))
				fmt.Printf("udp-fast group=%d packets=%d repair=%d src=%.2fMiB payload=%.2fMiB comp=%s\n",
					b.Meta.ID, packetCount, repairPackets, float64(b.Meta.UncompressedSize)/1024/1024, float64(len(b.Payload))/1024/1024, b.Meta.Compression)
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

func getUDPFastMissing(client *http.Client, baseURL, token, session string, id int) (UDPMissingResponse, error) {
	url := baseURL + "/udpfast/missing?session=" + urlQuery(session) + "&id=" + strconv.Itoa(id)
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
		return UDPMissingResponse{}, fmt.Errorf("GET /udpfast/missing status=%d %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	var out UDPMissingResponse
	err = json.NewDecoder(resp.Body).Decode(&out)
	return out, err
}

func sendUDPFastPacketsConn(conn *net.UDPConn, sessionHash uint64, bundleID int, payload []byte, packetPayload int, rateMbps float64, only []int) error {
	packetCount := (len(payload) + packetPayload - 1) / packetPayload
	indexes := packetIndexes(packetCount, only)
	var bytesPerSec float64
	if rateMbps > 0 {
		bytesPerSec = rateMbps * 1000 * 1000 / 8
	}
	startTime := time.Now()
	var pacedBytes int
	buf := make([]byte, udpFastHeaderBytes+packetPayload)
	for sent, idx := range indexes {
		n := fillUDPFastDataPacket(buf, sessionHash, bundleID, idx, packetCount, payload, packetPayload)
		if _, err := conn.Write(buf[:n]); err != nil {
			return err
		}
		if bytesPerSec > 0 {
			pacedBytes += n
			if (sent+1)%64 == 0 {
				if sleep := time.Until(startTime.Add(time.Duration(float64(pacedBytes) / bytesPerSec * float64(time.Second)))); sleep > 0 {
					time.Sleep(sleep)
				}
			}
		}
	}
	return nil
}

func resolveUDPPortRange(base string, count int) ([]*net.UDPAddr, error) {
	addrs, err := expandUDPPortRange(base, count)
	if err != nil {
		return nil, err
	}
	out := make([]*net.UDPAddr, len(addrs))
	for i, addr := range addrs {
		udpAddr, err := net.ResolveUDPAddr("udp", addr)
		if err != nil {
			return nil, err
		}
		out[i] = udpAddr
	}
	return out, nil
}

func sendUDPFastPacketsTo(pc net.PacketConn, addr net.Addr, sessionHash uint64, bundleID int, payload []byte, packetPayload int, rateMbps float64, only []int) error {
	packetCount := (len(payload) + packetPayload - 1) / packetPayload
	indexes := packetIndexes(packetCount, only)
	var bytesPerSec float64
	if rateMbps > 0 {
		bytesPerSec = rateMbps * 1000 * 1000 / 8
	}
	startTime := time.Now()
	var pacedBytes int
	buf := make([]byte, udpFastHeaderBytes+packetPayload)
	for sent, idx := range indexes {
		n := fillUDPFastDataPacket(buf, sessionHash, bundleID, idx, packetCount, payload, packetPayload)
		if _, err := pc.WriteTo(buf[:n], addr); err != nil {
			return err
		}
		if bytesPerSec > 0 {
			pacedBytes += n
			if (sent+1)%64 == 0 {
				if sleep := time.Until(startTime.Add(time.Duration(float64(pacedBytes) / bytesPerSec * float64(time.Second)))); sleep > 0 {
					time.Sleep(sleep)
				}
			}
		}
	}
	return nil
}

func packetIndexes(packetCount int, only []int) []int {
	if only != nil {
		return only
	}
	indexes := make([]int, packetCount)
	for i := range indexes {
		indexes[i] = i
	}
	return indexes
}

func fillUDPFastDataPacket(buf []byte, sessionHash uint64, bundleID, idx, packetCount int, payload []byte, packetPayload int) int {
	start := idx * packetPayload
	end := start + packetPayload
	if end > len(payload) {
		end = len(payload)
	}
	dataLen := end - start
	writeUDPFastHeader(buf, udpFastKindData, sessionHash, bundleID, idx, packetCount, dataLen)
	copy(buf[udpFastHeaderBytes:udpFastHeaderBytes+dataLen], payload[start:end])
	return udpFastHeaderBytes + dataLen
}

func (s *SourceServer) serveUDPFast(listen string) error {
	pc, err := net.ListenPacket("udp", listen)
	if err != nil {
		return err
	}
	if uc, ok := pc.(*net.UDPConn); ok {
		setUDPBuffers(uc)
	}
	defer pc.Close()
	buf := make([]byte, 65535)
	for {
		n, addr, err := pc.ReadFrom(buf)
		if err != nil {
			return err
		}
		kind, sessionHash, bundleID, _, _, _, ok := parseUDPFastPacket(buf[:n])
		if !ok || kind != udpFastKindHello {
			continue
		}
		key := udpFastKey(sessionHash, bundleID)
		s.udpFastMu.Lock()
		ub := s.udpFastBundles[key]
		s.udpFastMu.Unlock()
		if ub == nil {
			continue
		}
		ub.mu.Lock()
		ub.remote = addr
		ub.pc = pc
		if ub.started || ub.sending {
			ub.mu.Unlock()
			continue
		}
		ub.started = true
		ub.sending = true
		ub.mu.Unlock()
		go func(b *UDPFastSendBundle, remote net.Addr) {
			_ = sendUDPFastPacketsTo(pc, remote, b.sessionHash, b.meta.ID, b.payload, b.packetPayload, b.rateMbps, nil)
			b.mu.Lock()
			b.sending = false
			b.mu.Unlock()
		}(ub, addr)
	}
}

func (s *SourceServer) handleUDPFastPullStart(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	var req UDPFastPullStartRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Session == "" || req.ID < 0 || req.ID >= len(s.scan.Plans) {
		http.Error(w, "invalid udp-fast pull start", http.StatusBadRequest)
		return
	}
	if req.PacketPayload <= 0 || req.PacketPayload > 1400 {
		http.Error(w, "invalid packet payload", http.StatusBadRequest)
		return
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer enc.Close()
	b, err := buildBundle(s.scan.Plans[req.ID], req.Session, s.compress, s.verify, enc)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	sessionHash := hashSession(req.Session)
	packetCount := (len(b.Payload) + req.PacketPayload - 1) / req.PacketPayload
	key := udpFastKey(sessionHash, b.Meta.ID)
	s.udpFastMu.Lock()
	s.udpFastBundles[key] = &UDPFastSendBundle{
		meta:          b.Meta,
		sessionHash:   sessionHash,
		packetPayload: req.PacketPayload,
		packetCount:   packetCount,
		payload:       b.Payload,
		rateMbps:      req.RateMbps,
	}
	s.udpFastMu.Unlock()
	writeJSON(w, UDPFastPullStartResponse{Meta: b.Meta, SessionHash: sessionHash, PacketPayload: req.PacketPayload, PacketCount: packetCount})
}

func (s *SourceServer) handleUDPFastPullRepair(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	var req UDPFastPullRepairRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	key := udpFastKey(hashSession(req.Session), req.ID)
	s.udpFastMu.Lock()
	ub := s.udpFastBundles[key]
	s.udpFastMu.Unlock()
	if ub == nil {
		http.Error(w, "unknown udp-fast pull bundle", http.StatusNotFound)
		return
	}
	ub.mu.Lock()
	remote := ub.remote
	pc := ub.pc
	ub.mu.Unlock()
	if remote == nil {
		http.Error(w, "udp-fast client has not sent hello", http.StatusConflict)
		return
	}
	if pc == nil {
		http.Error(w, "udp-fast listener is not ready", http.StatusServiceUnavailable)
		return
	}
	if err := sendUDPFastPacketsTo(pc, remote, ub.sessionHash, ub.meta.ID, ub.payload, ub.packetPayload, req.RateMbps, req.Missing); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]any{"ok": true, "sent": len(req.Missing)})
}

func (s *SourceServer) handleUDPFastPullCommit(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(w, r) {
		return
	}
	var req FinishRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	id, _ := strconv.Atoi(r.URL.Query().Get("id"))
	key := udpFastKey(hashSession(req.Session), id)
	s.udpFastMu.Lock()
	delete(s.udpFastBundles, key)
	s.udpFastMu.Unlock()
	writeJSON(w, map[string]any{"ok": true})
}

func pullUDPFast(client *http.Client, baseURL, udpFrom, token, session string, totalGroups int, done map[int]bool, parallel, udpPayload, udpPorts int, rateMbps float64, receiver *Server, sourceBytes, payloadBytes *atomic.Int64) error {
	if udpPayload <= 0 || udpPayload > 1400 {
		return errors.New("-udp-payload must be 1..1400")
	}
	addrs, err := resolveUDPPortRange(udpFrom, udpPorts)
	if err != nil {
		return err
	}
	perWorkerRate := rateMbps
	if rateMbps > 0 && parallel > 1 {
		perWorkerRate = rateMbps / float64(parallel)
	}
	work := make(chan int)
	errCh := make(chan error, parallel)
	var wg sync.WaitGroup
	for i := 0; i < parallel; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for id := range work {
				addr := addrs[id%len(addrs)]
				meta, payload, repairPackets, err := pullUDPFastBundle(client, baseURL, addr, token, session, id, udpPayload, perWorkerRate)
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
				fmt.Printf("pull-udp-fast group=%d entries=%d repair=%d src=%.2fMiB payload=%.2fMiB comp=%s\n",
					meta.ID, len(meta.Entries), repairPackets, float64(meta.UncompressedSize)/1024/1024, float64(len(payload))/1024/1024, meta.Compression)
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

func pullUDPFastBundle(client *http.Client, baseURL string, addr *net.UDPAddr, token, session string, id, udpPayload int, rateMbps float64) (BundleMeta, []byte, int, error) {
	var startResp UDPFastPullStartResponse
	req := UDPFastPullStartRequest{Session: session, ID: id, PacketPayload: udpPayload, RateMbps: rateMbps}
	if err := postJSON(client, baseURL+"/udpfast/pull/start", token, req, &startResp); err != nil {
		return BundleMeta{}, nil, 0, err
	}
	conn, err := net.DialUDP("udp", nil, addr)
	if err != nil {
		return BundleMeta{}, nil, 0, err
	}
	setUDPBuffers(conn)
	defer conn.Close()
	recv := newUDPFastRecvBundle(startResp.Meta, startResp.SessionHash, startResp.PacketPayload, startResp.PacketCount)
	repairPackets := 0
	for round := 0; round < 80; round++ {
		for i := 0; i < 3; i++ {
			if err := sendUDPFastHello(conn, startResp.SessionHash, startResp.Meta.ID); err != nil {
				return BundleMeta{}, nil, repairPackets, err
			}
		}
		if err := readUDPFastInto(conn, recv, 300*time.Millisecond); err != nil {
			return BundleMeta{}, nil, repairPackets, err
		}
		missing := recv.missing()
		if missing.Complete {
			if err := postJSON(client, baseURL+"/udpfast/pull/commit?id="+strconv.Itoa(id), token, FinishRequest{Session: session}, nil); err != nil {
				return BundleMeta{}, nil, repairPackets, err
			}
			return startResp.Meta, recv.data, repairPackets, nil
		}
		repairPackets += len(missing.Missing)
		if len(missing.Missing) > 0 {
			for i := 0; i < 2; i++ {
				if err := sendUDPFastHello(conn, startResp.SessionHash, startResp.Meta.ID); err != nil {
					return BundleMeta{}, nil, repairPackets, err
				}
			}
			repairReq := UDPFastPullRepairRequest{Session: session, ID: id, Missing: missing.Missing, RateMbps: rateMbps}
			if err := postJSON(client, baseURL+"/udpfast/pull/repair", token, repairReq, nil); err != nil {
				if strings.Contains(err.Error(), "status=409") {
					fmt.Printf("pull-udp-fast group=%d repair round=%d waiting-for-hello\n", id, round+1)
					continue
				}
				return BundleMeta{}, nil, repairPackets, err
			}
		}
		fmt.Printf("pull-udp-fast group=%d repair round=%d missing=%d/%d\n", id, round+1, len(missing.Missing), missing.Total)
	}
	return BundleMeta{}, nil, repairPackets, fmt.Errorf("pull udp-fast group %d did not complete", id)
}

func sendUDPFastHello(conn *net.UDPConn, sessionHash uint64, bundleID int) error {
	var buf [udpFastHeaderBytes]byte
	writeUDPFastHeader(buf[:], udpFastKindHello, sessionHash, bundleID, 0, 0, 0)
	_, err := conn.Write(buf[:])
	return err
}

func readUDPFastInto(conn *net.UDPConn, recv *UDPFastRecvBundle, idle time.Duration) error {
	buf := make([]byte, 65535)
	for !recv.complete() {
		_ = conn.SetReadDeadline(time.Now().Add(idle))
		n, err := conn.Read(buf)
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				return nil
			}
			return err
		}
		kind, sessionHash, bundleID, index, count, dataLen, ok := parseUDPFastPacket(buf[:n])
		if !ok || kind != udpFastKindData || sessionHash != recv.sessionHash || bundleID != recv.meta.ID {
			continue
		}
		recv.store(index, count, bytes.Clone(buf[udpFastHeaderBytes:udpFastHeaderBytes+dataLen]))
	}
	return nil
}
