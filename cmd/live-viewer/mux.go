package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
)

// The page follows one SSE stream per session. A browser opens at most six
// HTTP/1.1 connections per origin, so with six streams open every other
// request (the list poll, a new session's stream) waits until the server ends
// one of them. The mux carries all of a page's session streams over a single
// SSE connection instead: this process opens the upstream streams and relays
// their frames, tagged with the page's subscription number.
//
//	GET  /mux                  SSE: hello {id}, then frame/start/end events
//	POST /mux/{id}/open        {sub, session, lastEventId}
//	POST /mux/{id}/close       {sub}
type mux struct {
	api     *url.URL
	repo    string
	tok     *tokenSource
	client  *http.Client
	mu      sync.Mutex
	clients map[string]*muxClient
}

type muxClient struct {
	ctx    context.Context
	wmu    sync.Mutex // serializes writes to w
	w      http.ResponseWriter
	flush  http.Flusher
	closed bool // under wmu: the handler returned, so w must not be used
	mu     sync.Mutex
	subs   map[int]context.CancelFunc
}

const muxPing = 15 * time.Second

// keySub names the subscription number in every frame/start/end event.
const keySub = "sub"

var errMuxClosed = errors.New("mux stream closed")

// sessionIDRe is the protocol's session ID. Its characters, ':' included,
// need no escaping in a path, and entire-api rejects an escaped ':'.
var sessionIDRe = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

func newMux(api *url.URL, repo string, tok *tokenSource) *mux {
	return &mux{api: api, repo: repo, tok: tok, client: &http.Client{}, clients: map[string]*muxClient{}}
}

func (m *mux) serveStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	var b [16]byte
	rand.Read(b[:])
	id := hex.EncodeToString(b[:])
	c := &muxClient{ctx: r.Context(), w: w, flush: flusher, subs: map[int]context.CancelFunc{}}
	m.mu.Lock()
	m.clients[id] = c
	m.mu.Unlock()
	defer func() {
		c.wmu.Lock()
		c.closed = true
		c.wmu.Unlock()
		m.mu.Lock()
		delete(m.clients, id)
		m.mu.Unlock()
		c.mu.Lock()
		for _, cancel := range c.subs {
			cancel()
		}
		c.mu.Unlock()
	}()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	if c.send("hello", map[string]string{"id": id}) != nil {
		return
	}
	t := time.NewTicker(muxPing)
	defer t.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-t.C:
			c.wmu.Lock()
			_, err := io.WriteString(w, ": ping\n\n")
			flusher.Flush()
			c.wmu.Unlock()
			if err != nil {
				return
			}
		}
	}
}

// send writes one SSE event with v as its JSON data.
func (c *muxClient) send(event string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("encode %s: %w", event, err)
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.closed {
		return errMuxClosed
	}
	if _, err := fmt.Fprintf(c.w, "event: %s\ndata: %s\n\n", event, data); err != nil {
		return fmt.Errorf("write %s: %w", event, err)
	}
	c.flush.Flush()
	return nil
}

func (m *mux) lookup(w http.ResponseWriter, r *http.Request) *muxClient {
	// A JSON body makes a cross-site request preflighted, so other pages
	// cannot drive a viewer's mux.
	if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		http.Error(w, "want application/json", http.StatusUnsupportedMediaType)
		return nil
	}
	m.mu.Lock()
	c := m.clients[r.PathValue("id")]
	m.mu.Unlock()
	if c == nil {
		http.Error(w, "no such mux stream", http.StatusNotFound)
	}
	return c
}

func (m *mux) open(w http.ResponseWriter, r *http.Request) {
	c := m.lookup(w, r)
	if c == nil {
		return
	}
	var req struct {
		Sub         int    `json:"sub"`
		Session     string `json:"session"`
		LastEventID string `json:"lastEventId"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil || !sessionIDRe.MatchString(req.Session) {
		http.Error(w, "want {sub, session, lastEventId?}, session matching "+sessionIDRe.String(), http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithCancel(c.ctx)
	c.mu.Lock()
	if old := c.subs[req.Sub]; old != nil {
		old()
	}
	c.subs[req.Sub] = cancel
	c.mu.Unlock()
	go func() {
		defer func() {
			cancel()
			c.mu.Lock()
			delete(c.subs, req.Sub)
			c.mu.Unlock()
		}()
		m.relay(ctx, c, req.Sub, req.Session, req.LastEventID)
	}()
	w.WriteHeader(http.StatusNoContent)
}

func (m *mux) close(w http.ResponseWriter, r *http.Request) {
	c := m.lookup(w, r)
	if c == nil {
		return
	}
	var req struct {
		Sub int `json:"sub"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1024)).Decode(&req); err != nil {
		http.Error(w, "want {sub}", http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	if cancel := c.subs[req.Sub]; cancel != nil {
		cancel()
	}
	c.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

// relay follows one session's upstream SSE stream and forwards its frames.
// It always ends with an "end" event, unless the page closed the subscription.
func (m *mux) relay(ctx context.Context, c *muxClient, sub int, session, lastEventID string) {
	end := map[string]any{keySub: sub}
	defer func() {
		if ctx.Err() != nil {
			return // the page closed it, or left
		}
		if err := c.send("end", end); err != nil && !errors.Is(err, errMuxClosed) {
			log.Printf("mux: %v", err)
		}
	}()
	u := m.api.JoinPath("api/v0/repos", m.repo, "stream/sessions", session, "events")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		end["error"] = err.Error()
		return
	}
	req.Header.Set("Accept", "text/event-stream")
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	if t, err := m.tok.get(); err == nil {
		req.Header.Set("Authorization", "Bearer "+t)
	}
	resp, err := m.client.Do(req)
	if err != nil {
		end["error"] = err.Error()
		return
	}
	defer resp.Body.Close()
	end["status"] = resp.StatusCode
	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode == http.StatusUnauthorized {
			m.tok.reset()
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 512))
		if err != nil {
			end["error"] = err.Error()
		}
		end["body"] = string(body)
		return
	}
	if c.send("start", map[string]any{keySub: sub}) != nil {
		return
	}
	br := bufio.NewReader(resp.Body)
	var event, id string
	var data []string
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			if ctx.Err() == nil && err != io.EOF {
				end["error"] = err.Error()
			}
			return
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if len(data) > 0 {
				f := map[string]any{keySub: sub, "event": event, "id": id, "data": strings.Join(data, "\n")}
				if f["event"] == "" {
					f["event"] = "message"
				}
				if c.send("frame", f) != nil {
					return
				}
			}
			event, id, data = "", "", nil
			continue
		}
		if line[0] == ':' {
			continue
		}
		field, val, _ := strings.Cut(line, ":")
		val = strings.TrimPrefix(val, " ")
		switch field {
		case "event":
			event = val
		case "data":
			data = append(data, val)
		case "id":
			id = val
		}
	}
}
