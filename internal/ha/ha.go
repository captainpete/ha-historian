// Package ha is a read-only Home Assistant client: current states, recorder history, long-term statistics.
//
// Everything here works for a non-admin user. Nothing calls a service or writes to Home Assistant.
package ha

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// HistoryBatch is the number of entity ids per history request; it keeps the URL well under common
// request-line limits.
const HistoryBatch = 50

type StateRow struct {
	EntityID string
	TS       time.Time // Home Assistant's last_changed
	State    string
}

type State struct {
	EntityID   string         `json:"entity_id"`
	State      string         `json:"state"`
	Attributes map[string]any `json:"attributes"`
}

// Attr returns a string attribute, or nil when it is absent or not a string.
func (s State) Attr(name string) *string {
	if v, ok := s.Attributes[name].(string); ok {
		return &v
	}
	return nil
}

type Error struct{ msg string }

func (e *Error) Error() string { return e.msg }

func Chunks[T any](items []T, n int) [][]T {
	var out [][]T
	for len(items) > n {
		out = append(out, items[:n])
		items = items[n:]
	}
	if len(items) > 0 {
		out = append(out, items)
	}
	return out
}

func iso(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.999999-07:00") }

type historyItem struct {
	EntityID    string `json:"entity_id"`
	State       string `json:"state"`
	LastChanged string `json:"last_changed"`
}

// ParseHistory flattens a minimal_response history payload: only each entity's first row carries its entity_id.
func ParseHistory(body []byte) ([]StateRow, error) {
	var payload [][]historyItem
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}
	var rows []StateRow
	for _, series := range payload {
		if len(series) == 0 {
			continue
		}
		id := series[0].EntityID
		for _, it := range series {
			ts, err := time.Parse(time.RFC3339Nano, it.LastChanged)
			if err != nil {
				return nil, fmt.Errorf("%s: last_changed %q: %w", id, it.LastChanged, err)
			}
			rows = append(rows, StateRow{id, ts.UTC(), it.State})
		}
	}
	return rows, nil
}

type Client struct {
	HTTP  *http.Client
	URL   string
	token string
}

func New(httpClient *http.Client, baseURL, token string) *Client {
	return &Client{HTTP: httpClient, URL: strings.TrimRight(baseURL, "/"), token: token}
}

func (c *Client) get(ctx context.Context, path string, query url.Values) ([]byte, error) {
	u := c.URL + path
	if query != nil {
		u += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, &Error{fmt.Sprintf("GET %s: HTTP %d", path, resp.StatusCode)}
	}
	return io.ReadAll(resp.Body)
}

func (c *Client) States(ctx context.Context) ([]State, error) {
	body, err := c.get(ctx, "/api/states", nil)
	if err != nil {
		return nil, err
	}
	var states []State
	return states, json.Unmarshal(body, &states)
}

// History returns state changes up to end, without attributes. end_time is always passed: without it Home
// Assistant returns only one day.
//
// Each entity's series starts with its state at start, stamped start (when Home Assistant knows it), followed
// by the changes with start < last_changed <= end; Home Assistant compares each row with the one before, so
// only real changes come back. skip_initial_state is deliberately not used: with it the first row of a window
// can be an update that did not change the state (an attribute-only change, or a state restored after a
// restart), so every window boundary could add a repeat of the same state.
func (c *Client) History(ctx context.Context, entityIDs []string, start, end time.Time) ([]StateRow, error) {
	var rows []StateRow
	for _, batch := range Chunks(entityIDs, HistoryBatch) {
		q := url.Values{
			"end_time":         {iso(end)},
			"filter_entity_id": {strings.Join(batch, ",")},
			"minimal_response": {""},
			"no_attributes":    {""},
		}
		body, err := c.get(ctx, "/api/history/period/"+url.PathEscape(iso(start)), q)
		if err != nil {
			return nil, err
		}
		got, err := ParseHistory(body)
		if err != nil {
			return nil, err
		}
		rows = append(rows, got...)
	}
	return rows, nil
}
