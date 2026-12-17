package driver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
)

// bqServer is a test double for the BigQuery REST API.
type bqServer struct {
	*httptest.Server
	mu       sync.Mutex
	handler  func(r *http.Request, state *bqServerState) response
	requests []requestLog
}

type requestLog struct {
	method string
	path   string
}

type bqServerState struct {
	queryCount   int
	pollCount    int
	pageCount    int
	pageTokenOut string
	pageTokenIn  string
}

type response struct {
	status int
	body   any
}

func newBQServer() *bqServer {
	return &bqServer{}
}

func (s *bqServer) snapshot() []requestLog {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]requestLog, len(s.requests))
	copy(out, s.requests)
	return out
}

func (s *bqServer) setHandler(h func(r *http.Request, state *bqServerState) response) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handler = h
}

func (s *bqServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests = append(s.requests, requestLog{method: r.Method, path: r.URL.Path})
	handler := s.handler
	s.mu.Unlock()

	state := &bqServerState{}
	resp := handler(r, state)

	w.Header().Set("Content-Type", "application/json; charset=UTF-8")
	w.WriteHeader(resp.status)
	_ = json.NewEncoder(w).Encode(resp.body)
}

func (s *bqServer) httpClient() *http.Client {
	return s.Server.Client()
}

func (s *bqServer) start() {
	s.Server = httptest.NewServer(s)
}

// googleapiErrorBody returns an error body that the generated BigQuery client
// decodes into a *googleapi.Error.
func googleapiErrorBody(code int, reason, message string) map[string]any {
	return map[string]any{
		"error": map[string]any{
			"code":    code,
			"message": message,
			"errors": []map[string]any{
				{"reason": reason, "message": message},
			},
		},
	}
}

// tableSchema returns a minimal BigQuery table schema.
func tableSchema(columns []string) map[string]any {
	fields := make([]map[string]any, len(columns))
	for i, name := range columns {
		fields[i] = map[string]any{"name": name, "type": "STRING"}
	}
	return map[string]any{"fields": fields}
}

// tableRows returns BigQuery table rows from string values.
func tableRows(rows [][]string) []map[string]any {
	out := make([]map[string]any, len(rows))
	for i, row := range rows {
		f := make([]map[string]any, len(row))
		for j, v := range row {
			f[j] = map[string]any{"v": v}
		}
		out[i] = map[string]any{"f": f}
	}
	return out
}

// tableUpdateRateLimitError returns the retryable table-update error.
func tableUpdateRateLimitError() map[string]any {
	return googleapiErrorBody(400, ReasonInvalidQuery, "Exceeded rate limits: too many table update operations for this table")
}
