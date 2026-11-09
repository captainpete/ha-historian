package ha

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// WebSocket does request/response over Home Assistant's websocket API, used for the recorder's statistics
// commands.
type WebSocket struct {
	conn *websocket.Conn
	next int
}

func (c *Client) WebSocket(ctx context.Context) (*WebSocket, error) {
	u := "ws" + strings.TrimPrefix(c.URL, "http") + "/api/websocket"
	conn, _, err := websocket.Dial(ctx, u, &websocket.DialOptions{HTTPClient: c.HTTP})
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(-1)
	ws := &WebSocket{conn: conn}
	var msg struct {
		Type string `json:"type"`
	}
	if err := wsjson.Read(ctx, conn, &msg); err != nil { // auth_required
		ws.Close()
		return nil, err
	}
	if err := wsjson.Write(ctx, conn, map[string]string{"type": "auth", "access_token": c.token}); err != nil {
		ws.Close()
		return nil, err
	}
	if err := wsjson.Read(ctx, conn, &msg); err != nil {
		ws.Close()
		return nil, err
	}
	if msg.Type != "auth_ok" {
		ws.Close()
		return nil, &Error{"websocket auth failed: " + msg.Type}
	}
	return ws, nil
}

func (ws *WebSocket) Close() error { return ws.conn.Close(websocket.StatusNormalClosure, "") }

// Call sends one command and decodes its result into out.
func (ws *WebSocket) Call(ctx context.Context, typ string, args map[string]any, out any) error {
	ws.next++
	id := ws.next
	msg := map[string]any{"id": id, "type": typ}
	for k, v := range args {
		msg[k] = v
	}
	if err := wsjson.Write(ctx, ws.conn, msg); err != nil {
		return err
	}
	for {
		var reply struct {
			ID      int             `json:"id"`
			Type    string          `json:"type"`
			Success bool            `json:"success"`
			Result  json.RawMessage `json:"result"`
			Error   json.RawMessage `json:"error"`
		}
		if err := wsjson.Read(ctx, ws.conn, &reply); err != nil {
			return err
		}
		if reply.ID != id || reply.Type != "result" {
			continue
		}
		if !reply.Success {
			return &Error{fmt.Sprintf("%s: %s", typ, reply.Error)}
		}
		return json.Unmarshal(reply.Result, out)
	}
}

type StatisticMeta struct {
	StatisticID string  `json:"statistic_id"`
	Source      *string `json:"source"`
	Unit        *string `json:"statistics_unit_of_measurement"`
	UnitClass   *string `json:"unit_class"`
	HasMean     *bool   `json:"has_mean"`
	HasSum      *bool   `json:"has_sum"`
	Name        *string `json:"name"`
}

func (ws *WebSocket) StatisticIDs(ctx context.Context) ([]StatisticMeta, error) {
	var out []StatisticMeta
	return out, ws.Call(ctx, "recorder/list_statistic_ids", nil, &out)
}

type StatisticRow struct {
	StatisticID string    `json:"-"`
	Start       time.Time `json:"-"`
	Mean        *float64  `json:"mean"`
	Min         *float64  `json:"min"`
	Max         *float64  `json:"max"`
	State       *float64  `json:"state"`
	Sum         *float64  `json:"sum"`
}

// ParseStatistics flattens a statistics_during_period result into rows.
func ParseStatistics(result map[string][]json.RawMessage) ([]StatisticRow, error) {
	var rows []StatisticRow
	for sid, items := range result {
		for _, raw := range items {
			var r StatisticRow
			var start struct {
				Start float64 `json:"start"` // milliseconds since the epoch
			}
			if err := json.Unmarshal(raw, &r); err != nil {
				return nil, err
			}
			if err := json.Unmarshal(raw, &start); err != nil {
				return nil, err
			}
			r.StatisticID = sid
			r.Start = time.UnixMilli(int64(start.Start)).UTC()
			rows = append(rows, r)
		}
	}
	return rows, nil
}

func (ws *WebSocket) Statistics(ctx context.Context, ids []string, start, end time.Time, period string) ([]StatisticRow, error) {
	var result map[string][]json.RawMessage
	err := ws.Call(ctx, "recorder/statistics_during_period", map[string]any{
		"start_time":    iso(start),
		"end_time":      iso(end),
		"statistic_ids": ids,
		"period":        period,
		"types":         []string{"mean", "min", "max", "state", "sum"},
	}, &result)
	if err != nil {
		return nil, err
	}
	return ParseStatistics(result)
}
