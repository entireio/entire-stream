package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// maxResends bounds the resends of one batch, so a server that keeps refusing
// it ends the run instead of looping.
const maxResends = 5

// sender posts one stream's events in order. entire-api acks the highest
// contiguous seq it stores and ignores events at or below it, so resending
// from the ack is always safe.
type sender struct {
	client *http.Client
	url    string
	token  string
	out    io.Writer
	events []event // every event of the stream so far: events[i].Seq == i+1
	ack    int64
}

type ackBody struct {
	Ack  int64  `json:"ack"`
	Code string `json:"code"`
}

// send posts batch, and anything earlier still unacked, until the server
// acks it all. A 409 seq_gap resends from the server's ack; any other
// refusal ends the run.
func (s *sender) send(ctx context.Context, batch []event) error {
	s.events = append(s.events, batch...)
	last := s.events[len(s.events)-1].Seq
	for resends := 0; s.ack < last; resends++ {
		if resends > maxResends {
			return fmt.Errorf("seq %d still unacked after %d resends", s.ack+1, maxResends)
		}
		status, raw, err := s.post(ctx, s.events[s.ack:])
		if err != nil {
			return err
		}
		var body ackBody
		jsonErr := json.Unmarshal(raw, &body)
		switch {
		case jsonErr == nil && status == http.StatusOK && body.Ack >= 0 && body.Ack <= last:
			s.ack = body.Ack
			fmt.Fprintf(s.out, "  ack %d\n", s.ack)
		case jsonErr == nil && status == http.StatusConflict && body.Code == "seq_gap" && body.Ack >= 0 && body.Ack <= last:
			fmt.Fprintf(s.out, "  seq_gap: the server holds up to %d; resending from %d\n", body.Ack, body.Ack+1)
			s.ack = body.Ack
		default:
			return fmt.Errorf("POST %s: %d %s", s.url, status, strings.TrimSpace(string(raw)))
		}
	}
	return nil
}

func (s *sender) post(ctx context.Context, events []event) (int, []byte, error) {
	payload, err := json.Marshal(map[string]any{"events": events})
	if err != nil {
		return 0, nil, fmt.Errorf("encode events: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(payload))
	if err != nil {
		return 0, nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+s.token)
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("POST %s: %w", s.url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return 0, nil, fmt.Errorf("read response: %w", err)
	}
	return resp.StatusCode, raw, nil
}
