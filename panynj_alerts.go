package pathgtfsrt

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/benbjohnson/clock"
	gtfs "github.com/jamespfennell/path-train-gtfs-realtime/proto/gtfsrt"
)

const (
	panynjAlertsURL      = "https://www.panynj.gov/bin/portauthority/alerts?agency=PATH"
	panynjAlertsPeriod   = time.Minute
	panynjAlertsMaxAge   = 5 * time.Minute
	panynjAlertsMaxBytes = 1 << 20
)

// PanynjAlerts serves the most recent valid PATH service alerts snapshot.
type PanynjAlerts struct {
	clock clock.Clock
	mu    sync.RWMutex
	data  []byte
	at    time.Time
}

// NewPanynjAlerts starts polling the Port Authority immediately and every minute.
func NewPanynjAlerts(ctx context.Context, client *http.Client) *PanynjAlerts {
	return startPanynjAlerts(ctx, client, panynjAlertsURL, clock.New())
}

func startPanynjAlerts(ctx context.Context, client *http.Client, url string, clk clock.Clock) *PanynjAlerts {
	feed := &PanynjAlerts{clock: clk}
	ticker := clk.Ticker(panynjAlertsPeriod)
	go func() {
		defer ticker.Stop()
		for ctx.Err() == nil {
			if err := feed.refresh(ctx, client, url); err != nil && ctx.Err() == nil {
				log.Printf("PATH service alerts refresh failed: %v", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return feed
}

func (f *PanynjAlerts) refresh(ctx context.Context, client *http.Client, url string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download alerts: HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, panynjAlertsMaxBytes+1))
	if err != nil {
		return err
	}
	if len(data) > panynjAlertsMaxBytes {
		return fmt.Errorf("alerts response exceeds %d bytes", panynjAlertsMaxBytes)
	}
	alerts, err := decodePanynjAlerts(data)
	if err != nil {
		return err
	}
	now := f.clock.Now()
	snapshot := marshalFeed(buildPanynjAlerts(now, alerts))
	f.mu.Lock()
	f.data, f.at = snapshot, now
	f.mu.Unlock()
	return nil
}

func (f *PanynjAlerts) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	f.mu.RLock()
	data, at := f.data, f.at
	f.mu.RUnlock()

	w.Header().Set("Cache-Control", "no-store")
	if data == nil || f.clock.Now().Sub(at) >= panynjAlertsMaxAge {
		http.Error(w, "PATH service alerts are unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.Write(data)
}

type panynjAlert struct {
	IncidentID json.Number `json:"ebid,omitempty"`
	UpdateID   json.Number `json:"ebmid,omitempty"`
	MessageID  json.Number `json:"messageid,omitempty"`
	SentDate   string      `json:"sentdate2"`
	Subject    string      `json:"Subject"`
	Message    string      `json:"SentMessage"`
	State      string      `json:"state"`

	id     string
	sentAt time.Time
}

func decodePanynjAlerts(data []byte) (map[string]panynjAlert, error) {
	if !utf8.Valid(data) {
		return nil, fmt.Errorf("alerts response contains invalid UTF-8")
	}
	data = bytes.TrimSpace(data)
	if len(data) > 0 && data[0] == '{' {
		// The Port Authority site also accepts an envelope with a data array.
		var envelope struct{ Data json.RawMessage }
		if err := json.Unmarshal(data, &envelope); err != nil {
			return nil, fmt.Errorf("decode alerts envelope: %w", err)
		}
		data = bytes.TrimSpace(envelope.Data)
	}
	if len(data) == 0 || data[0] != '[' {
		return nil, fmt.Errorf("expected a PATH alerts array")
	}
	var rows []panynjAlert
	if err := json.Unmarshal(data, &rows); err != nil {
		return nil, fmt.Errorf("decode alerts: %w", err)
	}

	latest := make(map[string]panynjAlert, len(rows))
	for i, row := range rows {
		if err := row.validate(); err != nil {
			return nil, fmt.Errorf("invalid PATH alert at index %d: %w", i, err)
		}
		if previous, ok := latest[row.id]; ok {
			order := comparePanynjAlerts(row, previous)
			if order == 0 && row != previous {
				return nil, fmt.Errorf("conflicting versions of PATH alert at index %d", i)
			}
			if order <= 0 {
				continue
			}
		}
		latest[row.id] = row
	}
	return latest, nil
}

func (a *panynjAlert) validate() error {
	for _, id := range []json.Number{a.IncidentID, a.MessageID, a.UpdateID} {
		if id == "" {
			continue
		}
		if n, err := id.Int64(); err != nil || n <= 0 {
			return fmt.Errorf("expected a positive numeric ID")
		}
	}
	switch {
	case a.IncidentID != "":
		id, _ := a.IncidentID.Int64()
		a.id = "panynj-ebid-" + strconv.FormatInt(id, 10)
	case a.MessageID != "":
		id, _ := a.MessageID.Int64()
		a.id = "panynj-message-" + strconv.FormatInt(id, 10)
	default:
		return fmt.Errorf("missing incident and message IDs")
	}
	const prefix, suffix = "/Date(", ")/"
	if !strings.HasPrefix(a.SentDate, prefix) || !strings.HasSuffix(a.SentDate, suffix) {
		return fmt.Errorf("invalid sentdate2")
	}
	millis := strings.TrimSuffix(strings.TrimPrefix(a.SentDate, prefix), suffix)
	ms, err := strconv.ParseInt(millis, 10, 64)
	if err != nil || ms <= 0 {
		return fmt.Errorf("invalid sentdate2")
	}
	a.sentAt = time.UnixMilli(ms)
	a.State = strings.ToLower(strings.TrimSpace(a.State))
	if a.State != "open" && a.State != "closed" {
		return fmt.Errorf("expected an open or closed state")
	}
	if strings.TrimSpace(a.Subject) == "" || strings.TrimSpace(a.Message) == "" {
		return fmt.Errorf("missing subject or message")
	}
	return nil
}

func comparePanynjAlerts(a, b panynjAlert) int {
	if a.sentAt.Before(b.sentAt) {
		return -1
	}
	if a.sentAt.After(b.sentAt) {
		return 1
	}
	aMessage, _ := a.MessageID.Int64()
	bMessage, _ := b.MessageID.Int64()
	if aMessage != bMessage {
		if aMessage > bMessage {
			return 1
		}
		return -1
	}
	aUpdate, _ := a.UpdateID.Int64()
	bUpdate, _ := b.UpdateID.Int64()
	if aUpdate > bUpdate {
		return 1
	}
	if aUpdate < bUpdate {
		return -1
	}
	return 0
}

func buildPanynjAlerts(now time.Time, latest map[string]panynjAlert) *gtfs.FeedMessage {
	feed := &gtfs.FeedMessage{
		Header: &gtfs.FeedHeader{
			GtfsRealtimeVersion: ptr("2.0"),
			Incrementality:      gtfs.FeedHeader_FULL_DATASET.Enum(),
			Timestamp:           ptr(uint64(now.Unix())),
		},
	}
	for _, alert := range latest {
		feed.Entity = append(feed.Entity, alert.entities(now)...)
	}
	sort.Slice(feed.Entity, func(i, j int) bool {
		return feed.Entity[i].GetId() < feed.Entity[j].GetId()
	})
	return feed
}

func (a panynjAlert) entity(id string, selectors []*gtfs.EntitySelector, effect *gtfs.Alert_Effect, periods ...*gtfs.TimeRange) *gtfs.FeedEntity {
	return &gtfs.FeedEntity{
		Id: ptr(id),
		Alert: &gtfs.Alert{
			HeaderText:      panynjAlertText(a.Subject),
			DescriptionText: panynjAlertText(a.Message),
			InformedEntity:  selectors,
			ActivePeriod:    periods,
			Effect:          effect,
		},
	}
}

func panynjAlertText(s string) *gtfs.TranslatedString {
	return &gtfs.TranslatedString{
		Translation: []*gtfs.TranslatedString_Translation{{Text: ptr(s), Language: ptr("en")}},
	}
}
