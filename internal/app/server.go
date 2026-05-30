package app

import (
	"bytes"
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"distdb/internal/cluster"
	"distdb/internal/config"
	"distdb/internal/db"
	"distdb/internal/httpapi"
	"distdb/internal/mapreduce"
	"distdb/internal/repository"
	"distdb/internal/security"
	"distdb/internal/ui"
)

type Server struct {
	cfg        config.Config
	db         *sql.DB
	repo       *repository.Repository
	mux        *http.ServeMux
	httpClient *http.Client
	role       atomic.Value
	masterID   atomic.Value
	peerHealth sync.Map
	shardMeta  sync.Map
}

type healthState struct {
	ID        string `json:"id"`
	Role      string `json:"role"`
	MasterID  string `json:"master_id"`
	Healthy   bool   `json:"healthy"`
	Timestamp string `json:"timestamp"`
}

type shardPlacement struct {
	Primary  string   `json:"primary"`
	Replicas []string `json:"replicas"`
}

func LoadConfig(defaultRole string) (config.Config, error) {
	return config.Load(defaultRole)
}

func NewServer(cfg config.Config) (*Server, error) {
	server := &Server{
		cfg:        cfg,
		mux:        http.NewServeMux(),
		httpClient: &http.Client{Timeout: 8 * time.Second},
	}

	if shouldOpenDB(cfg.Role) {
		conn, err := db.Open(cfg.MySQLDSN)
		if err != nil {
			return nil, err
		}
		server.db = conn
		server.repo = repository.New(conn, cfg.NodeID)
	}

	server.role.Store(cfg.Role)
	server.masterID.Store(server.initialMasterID())
	server.routes()
	return server, nil
}

func shouldOpenDB(role string) bool {
	switch role {
	case "worker", "replica":
		return true
	default:
		return false
	}
}

func (s *Server) Start() error {
	if participatesInFailover(s.currentRole()) {
		go s.runHeartbeatLoop()
	}
	address := s.cfg.BindAddress + ":" + s.cfg.Port
	fmt.Printf("node=%s role=%s listening=%s master=%s peers=%d bonus_workers=%d\n",
		s.cfg.NodeID, s.currentRole(), address, s.currentMasterID(), len(s.cfg.Peers), len(s.cfg.BonusWorkers))
	server := &http.Server{
		Addr:    address,
		Handler: s.mux,
	}
	if !s.cfg.TLSEnabled {
		return server.ListenAndServe()
	}

	certificate, err := security.LoadOrCreateCertificate(s.cfg.TLSCertFile, s.cfg.TLSKeyFile)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	tlsConfig := security.NewTLSConfig(certificate)
	return server.Serve(tls.NewListener(listener, tlsConfig))
}

func participatesInFailover(role string) bool {
	return role == "master" || role == "worker" || role == "leader" || role == "replica"
}

func (s *Server) routes() {
	switch s.cfg.Role {
	case "gateway":
		s.gatewayRoutes()
	case "reducer":
		s.reducerRoutes()
	default:
		s.dataNodeRoutes()
	}
}

func (s *Server) gatewayRoutes() {
	staticFS, _ := fs.Sub(ui.Assets, "static")
	s.mux.Handle("/", http.FileServer(http.FS(staticFS)))
	s.mux.HandleFunc("/api/v1/cluster/status", s.proxyToMaster("/internal/master/cluster/status"))
	s.mux.HandleFunc("/api/v1/databases", s.proxyToMaster("/internal/master/databases"))
	s.mux.HandleFunc("/api/v1/tables", s.proxyToMaster("/internal/master/tables"))
	s.mux.HandleFunc("/api/v1/records", s.proxyToMaster("/internal/master/records"))
	s.mux.HandleFunc("/api/v1/search", s.proxyToMaster("/internal/master/search"))
	s.mux.HandleFunc("/api/v1/tasks/map-reduce/word-count", s.proxyToMaster("/internal/master/tasks/map-reduce/word-count"))
	s.mux.HandleFunc("/api/v1/bonus/analyze", s.proxyToMaster("/internal/master/bonus/analyze"))
	s.mux.HandleFunc("/internal/health", s.handleHealth)
}

func (s *Server) reducerRoutes() {
	s.mux.HandleFunc("/internal/health", s.handleHealth)
	s.mux.HandleFunc("/internal/reducer/word-count", s.handleReducerWordCount)
}

func (s *Server) dataNodeRoutes() {
	s.mux.HandleFunc("/internal/health", s.handleHealth)
	s.mux.HandleFunc("/api/v1/cluster/status", s.handleClusterStatus)
	s.mux.HandleFunc("/internal/master/cluster/status", s.handleClusterStatus)
	s.mux.HandleFunc("/internal/master/databases", s.handleMasterDatabases)
	s.mux.HandleFunc("/internal/master/tables", s.handleMasterTables)
	s.mux.HandleFunc("/internal/master/records", s.handleMasterRecords)
	s.mux.HandleFunc("/internal/master/search", s.handleMasterSearch)
	s.mux.HandleFunc("/internal/master/tasks/map-reduce/word-count", s.handleMasterMapReduce)
	s.mux.HandleFunc("/internal/master/bonus/analyze", s.handleBonusAnalyze)
	s.mux.HandleFunc("/internal/replicate", s.handleReplicate)
	s.mux.HandleFunc("/internal/worker/select", s.handleWorkerSelect)
	s.mux.HandleFunc("/internal/worker/search", s.handleWorkerSearch)
	s.mux.HandleFunc("/internal/tasks/word-count", s.handleInternalWordCount)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	httpapi.WriteJSON(w, http.StatusOK, healthState{
		ID:        s.cfg.NodeID,
		Role:      s.currentRole(),
		MasterID:  s.currentMasterID(),
		Healthy:   true,
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	})
}

func (s *Server) handleClusterStatus(w http.ResponseWriter, r *http.Request) {
	peers := make([]map[string]any, 0, len(s.cfg.Peers))
	for _, peer := range s.cfg.Peers {
		status, _ := s.peerHealth.Load(peer.ID)
		peers = append(peers, map[string]any{
			"id":       peer.ID,
			"url":      peer.URL,
			"role":     peer.Role,
			"priority": peer.Priority,
			"status":   status,
		})
	}

	httpapi.WriteJSON(w, http.StatusOK, map[string]any{
		"node_id":       s.cfg.NodeID,
		"role":          s.currentRole(),
		"master_id":     s.currentMasterID(),
		"peers":         peers,
		"bonus_workers": s.cfg.BonusWorkers,
	})
}

func (s *Server) proxyToMaster(targetPath string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		masterURL, err := s.discoverMasterURL()
		if err != nil {
			httpapi.WriteError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			httpapi.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}

		target := masterURL + targetPath
		if raw := r.URL.RawQuery; raw != "" {
			target += "?" + raw
		}

		req, err := http.NewRequestWithContext(r.Context(), r.Method, target, bytes.NewReader(body))
		if err != nil {
			httpapi.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Forwarded-By", s.cfg.NodeID)

		resp, err := s.httpClient.Do(req)
		if err != nil {
			httpapi.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		defer resp.Body.Close()
		payload, _ := io.ReadAll(resp.Body)
		copyHeaders(w.Header(), resp.Header)
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(payload)
	}
}

func copyHeaders(dst, src http.Header) {
	for key, values := range src {
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

func (s *Server) handleMasterDatabases(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost, http.MethodDelete:
		if !s.ensureMaster(w) {
			return
		}
		var req cluster.DatabaseRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			httpapi.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		action := "create_database"
		if r.Method == http.MethodDelete {
			action = "drop_database"
		}
		if err := s.dispatchReplication(cluster.ReplicationMessage{Action: action, Body: req}); err != nil {
			httpapi.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, map[string]any{"success": true, "action": action})
	default:
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Server) handleMasterTables(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost, http.MethodDelete:
		if !s.ensureMaster(w) {
			return
		}
		var req cluster.TableRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			httpapi.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		action := "create_table"
		if r.Method == http.MethodDelete {
			action = "drop_table"
		}
		if err := s.dispatchReplication(cluster.ReplicationMessage{Action: action, Body: req}); err != nil {
			httpapi.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, map[string]any{"success": true, "action": action})
	default:
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Server) handleMasterRecords(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		rows, err := s.collectWorkerSelections(r.URL.Query())
		if err != nil {
			httpapi.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, map[string]any{"success": true, "data": rows})
	case http.MethodPost:
		if !s.ensureMaster(w) {
			return
		}
		var req cluster.RecordInsertRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			httpapi.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := s.dispatchReplication(cluster.ReplicationMessage{Action: "insert_record", Body: req}); err != nil {
			httpapi.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusCreated, map[string]any{"success": true})
	case http.MethodPut:
		if !s.ensureMaster(w) {
			return
		}
		var req cluster.RecordUpdateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			httpapi.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := s.dispatchReplication(cluster.ReplicationMessage{Action: "update_record", Body: req}); err != nil {
			httpapi.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, map[string]any{"success": true})
	case http.MethodDelete:
		if !s.ensureMaster(w) {
			return
		}
		var req cluster.RecordDeleteRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			httpapi.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := s.dispatchReplication(cluster.ReplicationMessage{Action: "delete_record", Body: req}); err != nil {
			httpapi.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
		httpapi.WriteJSON(w, http.StatusOK, map[string]any{"success": true})
	default:
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Server) handleMasterSearch(w http.ResponseWriter, r *http.Request) {
	results, err := s.collectWorkerSearch(r.URL.Query())
	if err != nil {
		httpapi.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}
	httpapi.WriteJSON(w, http.StatusOK, map[string]any{"success": true, "data": results})
}

func (s *Server) handleMasterMapReduce(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if !s.ensureMaster(w) {
		return
	}

	var req cluster.MapReduceRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	chunks, err := mapreduce.SplitFile(req.FilePath, req.ChunkLines)
	if err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(chunks) == 0 {
		httpapi.WriteJSON(w, http.StatusOK, map[string]any{"success": true, "counts": map[string]int{}})
		return
	}

	workers := s.workerPeers()
	if len(workers) == 0 {
		httpapi.WriteError(w, http.StatusServiceUnavailable, "no workers available")
		return
	}

	results := make(chan map[string]int, len(chunks))
	errs := make(chan error, len(chunks))
	var wg sync.WaitGroup

	for index, chunk := range chunks {
		candidates := orderedChunkWorkers(workers, index, chunk)
		chunk := chunk
		wg.Add(1)
		go func() {
			defer wg.Done()
			counts, err := s.runWordCountWithFailover(candidates, chunk)
			if err != nil {
				errs <- err
				return
			}
			results <- counts
		}()
	}

	go func() {
		wg.Wait()
		close(results)
		close(errs)
	}()

	partials := make([]map[string]int, 0, len(chunks))
	for item := range results {
		partials = append(partials, item)
	}
	select {
	case err := <-errs:
		if err != nil {
			httpapi.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
	default:
	}

	finalCounts, err := s.callReducer(partials)
	if err != nil {
		httpapi.WriteError(w, http.StatusBadGateway, err.Error())
		return
	}

	httpapi.WriteJSON(w, http.StatusOK, map[string]any{
		"success": true,
		"chunks":  len(chunks),
		"counts":  finalCounts,
	})
}

func (s *Server) handleReducerWordCount(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req cluster.ReduceWordCountRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	merged := make(map[string]int)
	for _, partial := range req.Partials {
		for key, value := range partial {
			merged[key] += value
		}
	}
	httpapi.WriteJSON(w, http.StatusOK, cluster.WordCountResult{Counts: merged})
}

func (s *Server) handleBonusAnalyze(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if !s.ensureMaster(w) {
		return
	}

	var req cluster.BonusTaskRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.Text) == "" {
		httpapi.WriteError(w, http.StatusBadRequest, "text is required")
		return
	}
	if len(s.cfg.BonusWorkers) == 0 {
		httpapi.WriteError(w, http.StatusServiceUnavailable, "no bonus workers configured")
		return
	}

	type workerResponse struct {
		ID      string         `json:"id"`
		Kind    string         `json:"kind"`
		Payload map[string]any `json:"payload"`
	}

	results := make(chan workerResponse, len(s.cfg.BonusWorkers))
	errs := make(chan error, len(s.cfg.BonusWorkers))
	var wg sync.WaitGroup
	for _, worker := range s.cfg.BonusWorkers {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			payload, err := s.callBonusWorker(worker, req)
			if err != nil {
				errs <- err
				return
			}
			results <- workerResponse{ID: worker.ID, Kind: worker.Kind, Payload: payload}
		}()
	}
	go func() {
		wg.Wait()
		close(results)
		close(errs)
	}()

	out := make([]workerResponse, 0, len(s.cfg.BonusWorkers))
	for item := range results {
		out = append(out, item)
	}
	select {
	case err := <-errs:
		if err != nil {
			httpapi.WriteError(w, http.StatusBadGateway, err.Error())
			return
		}
	default:
	}

	httpapi.WriteJSON(w, http.StatusOK, map[string]any{"success": true, "workers": out})
}

func (s *Server) handleReplicate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	sourceID := r.Header.Get("X-Node-ID")
	sourceRole := r.Header.Get("X-Node-Role")
	body, err := io.ReadAll(r.Body)
	if err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if !s.isAllowedMasterSource(sourceID, sourceRole, body, r.Header.Get("X-Signature")) {
		httpapi.WriteError(w, http.StatusForbidden, "replication request rejected")
		return
	}

	var envelope struct {
		Action string          `json:"action"`
		Body   json.RawMessage `json:"body"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.applyReplication(envelope.Action, envelope.Body); err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	httpapi.WriteJSON(w, http.StatusOK, map[string]any{"success": true})
}

func (s *Server) handleWorkerSelect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if !s.authorizeInternalRead(r) {
		httpapi.WriteError(w, http.StatusForbidden, "unauthorized")
		return
	}
	filters := queryFilters(r.URL.Query().Get("filters"))
	rows, err := s.repo.SelectRecords(r.URL.Query().Get("database"), r.URL.Query().Get("table"), filters, intQuery(r, "limit", 50), intQuery(r, "offset", 0))
	if err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	httpapi.WriteJSON(w, http.StatusOK, map[string]any{"success": true, "data": rows})
}

func (s *Server) handleWorkerSearch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if !s.authorizeInternalRead(r) {
		httpapi.WriteError(w, http.StatusForbidden, "unauthorized")
		return
	}
	rows, err := s.repo.SearchRecords(
		r.URL.Query().Get("database"),
		r.URL.Query().Get("table"),
		r.URL.Query().Get("column"),
		r.URL.Query().Get("keyword"),
		intQuery(r, "limit", 25),
	)
	if err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	httpapi.WriteJSON(w, http.StatusOK, map[string]any{"success": true, "data": rows})
}

func (s *Server) handleInternalWordCount(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		httpapi.WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if !s.authorizeInternalRead(r) {
		httpapi.WriteError(w, http.StatusForbidden, "unauthorized")
		return
	}
	var job cluster.WordCountJob
	if err := json.NewDecoder(r.Body).Decode(&job); err != nil {
		httpapi.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	httpapi.WriteJSON(w, http.StatusOK, cluster.WordCountResult{Counts: mapreduce.CountWords(job.Chunk)})
}

func (s *Server) authorizeInternalRead(r *http.Request) bool {
	body, _ := io.ReadAll(r.Body)
	r.Body = io.NopCloser(bytes.NewReader(body))
	sourceID := r.Header.Get("X-Node-ID")
	return s.isKnownPeer(sourceID) && security.Verify(s.cfg.ReplicationKey, body, r.Header.Get("X-Signature"))
}

func (s *Server) ensureMaster(w http.ResponseWriter) bool {
	if s.currentRole() == "master" || s.currentRole() == "leader" {
		return true
	}
	httpapi.WriteError(w, http.StatusServiceUnavailable, "this node is not the active master")
	return false
}

func (s *Server) dispatchReplication(msg cluster.ReplicationMessage) error {
	workers := s.workerPeers()
	if len(workers) == 0 {
		return errors.New("no worker nodes available")
	}

	payload, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	signature := security.Sign(s.cfg.ReplicationKey, payload)
	targets := s.replicationTargets(msg, workers)
	if len(targets) == 0 {
		return errors.New("no healthy replication targets available")
	}
	results := make(chan error, len(targets))
	var wg sync.WaitGroup

	for _, worker := range targets {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, worker.URL+"/internal/replicate", bytes.NewReader(payload))
			if err != nil {
				results <- err
				return
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Node-ID", s.cfg.NodeID)
			req.Header.Set("X-Node-Role", "master")
			req.Header.Set("X-Signature", signature)
			resp, err := s.httpClient.Do(req)
			if err != nil {
				results <- err
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode >= 400 {
				body, _ := io.ReadAll(resp.Body)
				results <- fmt.Errorf("%s rejected replication: %s", worker.ID, strings.TrimSpace(string(body)))
				return
			}
			results <- nil
		}()
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	var failures []string
	for err := range results {
		if err != nil {
			failures = append(failures, err.Error())
		}
	}
	if len(failures) > 0 {
		return errors.New(strings.Join(failures, "; "))
	}
	return nil
}

func (s *Server) replicationTargets(msg cluster.ReplicationMessage, workers []cluster.Peer) []cluster.Peer {
	switch msg.Action {
	case "insert_record", "update_record", "delete_record":
		return s.replicationTargetsForData(msg, workers)
	default:
		return s.healthyWorkers(workers)
	}
}

func stableWorkerIndex(payload []byte, size int) int {
	hasher := fnv.New32a()
	_, _ = hasher.Write(payload)
	return int(hasher.Sum32()) % size
}

func (s *Server) replicationTargetsForData(msg cluster.ReplicationMessage, workers []cluster.Peer) []cluster.Peer {
	routeKey, ok := routeKeyForMessage(msg)
	if !ok {
		return s.healthyWorkers(workers)
	}

	if placement, ok := s.lookupShardPlacement(routeKey); ok {
		targets := s.targetsFromPlacement(placement, workers)
		if len(targets) >= min(2, len(workers)) {
			return targets
		}
	}

	index := stableWorkerIndex([]byte(routeKey), len(workers))
	ordered := orderWorkersFromIndex(workers, index)
	targets := s.firstNHealthy(ordered, min(2, len(workers)))
	if len(targets) == 0 {
		return nil
	}

	s.storeShardPlacement(routeKey, targets)
	return targets
}

func routeKeyForMessage(msg cluster.ReplicationMessage) (string, bool) {
	switch msg.Action {
	case "insert_record":
		req, ok := msg.Body.(cluster.RecordInsertRequest)
		if !ok {
			return "", false
		}
		return routeKeyFromValues(req.Database, req.Table, req.Values)
	case "update_record":
		req, ok := msg.Body.(cluster.RecordUpdateRequest)
		if !ok {
			return "", false
		}
		return routeKeyFromFilters(req.Database, req.Table, req.Filters)
	case "delete_record":
		req, ok := msg.Body.(cluster.RecordDeleteRequest)
		if !ok {
			return "", false
		}
		return routeKeyFromFilters(req.Database, req.Table, req.Filters)
	default:
		return "", false
	}
}

func routeKeyFromValues(database, table string, values map[string]any) (string, bool) {
	if id, ok := values["id"]; ok {
		return fmt.Sprintf("%s|%s|id|%v", database, table, id), true
	}
	return "", false
}

func routeKeyFromFilters(database, table string, filters map[string]any) (string, bool) {
	if len(filters) == 0 {
		return "", false
	}
	if id, ok := filters["id"]; ok {
		return fmt.Sprintf("%s|%s|id|%v", database, table, id), true
	}
	keys := sortedMapKeys(filters)
	parts := make([]string, 0, len(keys)+2)
	parts = append(parts, database, table)
	for _, key := range keys {
		parts = append(parts, key+"="+fmt.Sprint(filters[key]))
	}
	return strings.Join(parts, "|"), true
}

func (s *Server) lookupShardPlacement(routeKey string) (shardPlacement, bool) {
	value, ok := s.shardMeta.Load(routeKey)
	if !ok {
		return shardPlacement{}, false
	}
	placement, ok := value.(shardPlacement)
	return placement, ok
}

func (s *Server) storeShardPlacement(routeKey string, targets []cluster.Peer) {
	if routeKey == "" || len(targets) == 0 {
		return
	}
	placement := shardPlacement{Primary: targets[0].ID}
	for _, target := range targets[1:] {
		placement.Replicas = append(placement.Replicas, target.ID)
	}
	s.shardMeta.Store(routeKey, placement)
}

func (s *Server) targetsFromPlacement(placement shardPlacement, workers []cluster.Peer) []cluster.Peer {
	workerByID := make(map[string]cluster.Peer, len(workers))
	for _, worker := range workers {
		workerByID[worker.ID] = worker
	}

	targets := make([]cluster.Peer, 0, min(2, len(workers)))
	seen := make(map[string]bool, len(workers))
	addTarget := func(id string) {
		if seen[id] {
			return
		}
		worker, ok := workerByID[id]
		if !ok || !s.isWorkerHealthy(worker) {
			return
		}
		seen[id] = true
		targets = append(targets, worker)
	}

	addTarget(placement.Primary)
	for _, replicaID := range placement.Replicas {
		addTarget(replicaID)
	}
	if len(targets) >= min(2, len(workers)) {
		return targets
	}

	for _, worker := range workers {
		addTarget(worker.ID)
		if len(targets) >= min(2, len(workers)) {
			break
		}
	}
	return targets
}

func orderWorkersFromIndex(workers []cluster.Peer, index int) []cluster.Peer {
	ordered := make([]cluster.Peer, 0, len(workers))
	for offset := 0; offset < len(workers); offset++ {
		ordered = append(ordered, workers[(index+offset)%len(workers)])
	}
	return ordered
}

func (s *Server) firstNHealthy(workers []cluster.Peer, count int) []cluster.Peer {
	targets := make([]cluster.Peer, 0, count)
	for _, worker := range workers {
		if !s.isWorkerHealthy(worker) {
			continue
		}
		targets = append(targets, worker)
		if len(targets) == count {
			break
		}
	}
	return targets
}

func (s *Server) collectWorkerSelections(values url.Values) ([]map[string]any, error) {
	workers := s.workerPeers()
	if len(workers) == 0 {
		return nil, errors.New("no worker nodes available")
	}
	return s.fetchWorkerRows(workers, "/internal/worker/select", values)
}

func (s *Server) collectWorkerSearch(values url.Values) ([]map[string]any, error) {
	workers := s.workerPeers()
	if len(workers) == 0 {
		return nil, errors.New("no worker nodes available")
	}
	return s.fetchWorkerRows(workers, "/internal/worker/search", values)
}

func (s *Server) fetchWorkerRows(workers []cluster.Peer, path string, values url.Values) ([]map[string]any, error) {
	type workerResult struct {
		rows []map[string]any
		err  error
	}
	results := make(chan workerResult, len(workers))
	var wg sync.WaitGroup
	query := values.Encode()

	for _, worker := range workers {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			reqURL := worker.URL + path
			if query != "" {
				reqURL += "?" + query
			}
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, reqURL, bytes.NewReader(nil))
			if err != nil {
				results <- workerResult{err: err}
				return
			}
			req.Header.Set("X-Node-ID", s.cfg.NodeID)
			req.Header.Set("X-Signature", security.Sign(s.cfg.ReplicationKey, nil))
			resp, err := s.httpClient.Do(req)
			if err != nil {
				results <- workerResult{err: err}
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode >= 400 {
				body, _ := io.ReadAll(resp.Body)
				results <- workerResult{err: fmt.Errorf("%s query failed: %s", worker.ID, strings.TrimSpace(string(body)))}
				return
			}
			var payload struct {
				Data []map[string]any `json:"data"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
				results <- workerResult{err: err}
				return
			}
			results <- workerResult{rows: payload.Data}
		}()
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	merged := make([]map[string]any, 0)
	seen := map[string]bool{}
	failures := make([]string, 0)
	successes := 0
	for item := range results {
		if item.err != nil {
			failures = append(failures, item.err.Error())
			continue
		}
		successes++
		for _, row := range item.rows {
			keyBytes, _ := json.Marshal(row)
			key := string(keyBytes)
			if seen[key] {
				continue
			}
			seen[key] = true
			merged = append(merged, row)
		}
	}
	if successes == 0 && len(failures) > 0 {
		return nil, errors.New(strings.Join(failures, "; "))
	}
	return merged, nil
}

func (s *Server) healthyWorkers(workers []cluster.Peer) []cluster.Peer {
	targets := make([]cluster.Peer, 0, len(workers))
	for _, worker := range workers {
		if s.isWorkerHealthy(worker) {
			targets = append(targets, worker)
		}
	}
	return targets
}

func (s *Server) isWorkerHealthy(worker cluster.Peer) bool {
	status, ok := s.peerHealth.Load(worker.ID)
	if !ok {
		return true
	}
	return isPeerStatusHealthyString(fmt.Sprint(status))
}

func isPeerStatusHealthyString(status string) bool {
	if strings.TrimSpace(status) == "" {
		return true
	}
	return strings.HasPrefix(status, "up:")
}

func sortedMapKeys(values map[string]any) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func (s *Server) callReducer(partials []map[string]int) (map[string]int, error) {
	reducer := s.reducerPeer()
	if reducer.URL == "" {
		merged := make(map[string]int)
		for _, partial := range partials {
			for key, value := range partial {
				merged[key] += value
			}
		}
		return merged, nil
	}
	body, _ := json.Marshal(cluster.ReduceWordCountRequest{Partials: partials})
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, reducer.URL+"/internal/reducer/word-count", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		payload, _ := io.ReadAll(resp.Body)
		return nil, errors.New(strings.TrimSpace(string(payload)))
	}
	var result cluster.WordCountResult
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result.Counts, nil
}

func (s *Server) runHeartbeatLoop() {
	ticker := time.NewTicker(time.Duration(s.cfg.HeartbeatMillis) * time.Millisecond)
	defer ticker.Stop()
	for {
		s.checkPeers()
		<-ticker.C
	}
}

func orderedChunkWorkers(workers []cluster.Peer, index int, chunk string) []cluster.Peer {
	if len(workers) == 0 {
		return nil
	}
	seed := stableWorkerIndex([]byte(fmt.Sprintf("%d|%s", index, chunk)), len(workers))
	return orderWorkersFromIndex(workers, seed)
}

func (s *Server) runWordCountWithFailover(candidates []cluster.Peer, chunk string) (map[string]int, error) {
	var failures []string
	for _, worker := range candidates {
		if !s.isWorkerHealthy(worker) {
			failures = append(failures, worker.ID+" is down")
			continue
		}
		counts, err := s.runWordCount(worker, chunk)
		if err == nil {
			return counts, nil
		}
		failures = append(failures, err.Error())
	}
	if len(failures) == 0 {
		return nil, errors.New("no worker candidates available")
	}
	return nil, errors.New(strings.Join(failures, "; "))
}

func (s *Server) checkPeers() {
	masterAlive := s.currentMasterID() == s.cfg.NodeID && s.currentRole() == "master"
	for _, peer := range s.cfg.Peers {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, peer.URL+"/internal/health", nil)
		if err != nil {
			continue
		}
		resp, err := s.httpClient.Do(req)
		if err != nil {
			s.peerHealth.Store(peer.ID, "down")
			continue
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode >= 400 {
			s.peerHealth.Store(peer.ID, "down")
			continue
		}
		var health healthState
		if err := json.Unmarshal(body, &health); err == nil {
			s.peerHealth.Store(peer.ID, "up:"+health.Role)
			if health.Role == "master" || health.Role == "leader" {
				masterAlive = true
				s.masterID.Store(health.ID)
			}
		}
	}
	if !masterAlive {
		s.promoteIfEligible()
	}
}

func (s *Server) promoteIfEligible() {
	candidates := append([]cluster.Peer{}, s.workerPeers()...)
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].Priority < candidates[j].Priority
	})
	for _, candidate := range candidates {
		if candidate.ID == s.cfg.NodeID {
			s.role.Store("master")
			s.masterID.Store(s.cfg.NodeID)
			return
		}
		status, ok := s.peerHealth.Load(candidate.ID)
		if ok && strings.HasPrefix(fmt.Sprint(status), "up:") {
			s.masterID.Store(candidate.ID)
			return
		}
	}
}

func (s *Server) runWordCount(target cluster.Peer, chunk string) (map[string]int, error) {
	body, _ := json.Marshal(cluster.WordCountJob{Chunk: chunk})
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, target.URL+"/internal/tasks/word-count", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Node-ID", s.cfg.NodeID)
	req.Header.Set("X-Signature", security.Sign(s.cfg.ReplicationKey, body))
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		payload, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("worker %s failed: %s", target.ID, strings.TrimSpace(string(payload)))
	}
	var result cluster.WordCountResult
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result.Counts, nil
}

func (s *Server) callBonusWorker(worker cluster.BonusWorker, req cluster.BonusTaskRequest) (map[string]any, error) {
	body, _ := json.Marshal(req)
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, worker.URL+"/analyze", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Node-ID", s.cfg.NodeID)
	request.Header.Set("X-Signature", security.Sign(s.cfg.ReplicationKey, body))

	response, err := s.httpClient.Do(request)
	if err != nil {
		return nil, fmt.Errorf("bonus worker %s is unavailable: %w", worker.ID, err)
	}
	defer response.Body.Close()
	if response.StatusCode >= 400 {
		payload, _ := io.ReadAll(response.Body)
		return nil, fmt.Errorf("bonus worker %s returned %d: %s", worker.ID, response.StatusCode, strings.TrimSpace(string(payload)))
	}
	var payload map[string]any
	if err := json.NewDecoder(response.Body).Decode(&payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func (s *Server) isAllowedMasterSource(sourceID, sourceRole string, body []byte, signature string) bool {
	if !s.isKnownPeer(sourceID) {
		return false
	}
	if !security.Verify(s.cfg.ReplicationKey, body, signature) {
		return false
	}
	return sourceID == s.currentMasterID() || sourceRole == "master" || sourceRole == "leader"
}

func (s *Server) isKnownPeer(sourceID string) bool {
	if sourceID == s.cfg.NodeID {
		return true
	}
	for _, peer := range s.cfg.Peers {
		if peer.ID == sourceID {
			return true
		}
	}
	return false
}

func (s *Server) discoverMasterURL() (string, error) {
	if s.currentRole() == "master" || s.currentRole() == "leader" {
		return s.selfURL(), nil
	}
	for _, peer := range s.cfg.Peers {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, peer.URL+"/internal/health", nil)
		if err != nil {
			continue
		}
		resp, err := s.httpClient.Do(req)
		if err == nil && resp.StatusCode < 400 {
			var health healthState
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if json.Unmarshal(body, &health) == nil && (health.Role == "master" || health.Role == "leader") {
				s.masterID.Store(health.ID)
				return peer.URL, nil
			}
		}
		if resp != nil {
			resp.Body.Close()
		}
	}
	for _, peer := range s.cfg.Peers {
		if peer.ID == s.currentMasterID() {
			return peer.URL, nil
		}
	}
	return "", errors.New("no active master reachable from gateway")
}

func (s *Server) workerPeers() []cluster.Peer {
	workers := make([]cluster.Peer, 0)
	for _, peer := range s.cfg.Peers {
		if peer.Role == "worker" || peer.Role == "replica" {
			workers = append(workers, peer)
		}
	}
	if s.cfg.Role == "worker" || s.cfg.Role == "replica" {
		workers = append(workers, cluster.Peer{ID: s.cfg.NodeID, URL: s.selfURL(), Role: s.cfg.Role})
	}
	return workers
}

func (s *Server) selfURL() string {
	if s.cfg.NodeURL != "" {
		return s.cfg.NodeURL
	}
	return "http://127.0.0.1:" + s.cfg.Port
}

func (s *Server) reducerPeer() cluster.Peer {
	for _, peer := range s.cfg.Peers {
		if peer.Role == "reducer" {
			return peer
		}
	}
	return cluster.Peer{}
}

func (s *Server) initialMasterID() string {
	if s.cfg.Role == "master" || s.cfg.Role == "leader" {
		return s.cfg.NodeID
	}
	bestID := s.cfg.NodeID
	bestPriority := selfPriority(s.cfg)
	for _, peer := range s.cfg.Peers {
		if peer.Role == "master" || peer.Role == "leader" || peer.Priority < bestPriority {
			bestID = peer.ID
			bestPriority = peer.Priority
		}
	}
	return bestID
}

func (s *Server) currentRole() string {
	value, _ := s.role.Load().(string)
	if value == "" {
		return s.cfg.Role
	}
	return value
}

func (s *Server) currentMasterID() string {
	value, _ := s.masterID.Load().(string)
	if value == "" {
		return s.cfg.NodeID
	}
	return value
}

func selfPriority(cfg config.Config) int {
	for _, peer := range cfg.Peers {
		if peer.ID == cfg.NodeID {
			return peer.Priority
		}
	}
	return 1
}

func (s *Server) applyReplication(action string, body json.RawMessage) error {
	switch action {
	case "create_database":
		var req cluster.DatabaseRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return err
		}
		return s.repo.CreateDatabase(req.Name)
	case "drop_database":
		var req cluster.DatabaseRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return err
		}
		return s.repo.DropDatabase(req.Name)
	case "create_table":
		var req cluster.TableRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return err
		}
		return s.repo.CreateTable(req)
	case "drop_table":
		var req cluster.TableRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return err
		}
		return s.repo.DeleteTable(req.Database, req.Table)
	case "insert_record":
		var req cluster.RecordInsertRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return err
		}
		return s.repo.InsertRecord(req)
	case "update_record":
		var req cluster.RecordUpdateRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return err
		}
		_, err := s.repo.UpdateRecords(req)
		return err
	case "delete_record":
		var req cluster.RecordDeleteRequest
		if err := json.Unmarshal(body, &req); err != nil {
			return err
		}
		_, err := s.repo.DeleteRecords(req)
		return err
	default:
		return errors.New("unknown replication action")
	}
}

func queryFilters(raw string) map[string]any {
	filters := map[string]any{}
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		parts := strings.SplitN(pair, ":", 2)
		if len(parts) != 2 {
			continue
		}
		filters[parts[0]] = parts[1]
	}
	return filters
}

func intQuery(r *http.Request, key string, fallback int) int {
	value := strings.TrimSpace(r.URL.Query().Get(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func init() {
	if os.Getenv("TZ") == "" {
		_ = os.Setenv("TZ", "Africa/Cairo")
	}
}
