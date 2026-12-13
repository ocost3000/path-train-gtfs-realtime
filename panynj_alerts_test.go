package pathgtfsrt

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/benbjohnson/clock"
	gtfs "github.com/jamespfennell/path-train-gtfs-realtime/proto/gtfsrt"
	"google.golang.org/protobuf/proto"
)

const testIncident = "panynj-ebid-2896905512410619"

func TestPanynjAlertIncidentUpdates(t *testing.T) {
	now := time.UnixMilli(1797131900000)
	data := alertFixture(t, "updates")
	var updates []json.RawMessage
	if err := json.Unmarshal(data, &updates); err != nil {
		t.Fatal(err)
	}
	first := alertEntities(t, now, append(append([]byte{'['}, updates[1]...), ']'))
	if len(first) != 1 || first[0].GetId() != testIncident || first[0].GetAlert().GetEffect() != gtfs.Alert_NO_SERVICE {
		t.Fatalf("initial update = %v", first)
	}
	for _, records := range [][]json.RawMessage{updates, {updates[1], updates[0]}} {
		raw, err := json.Marshal(records)
		if err != nil {
			t.Fatal(err)
		}
		latest := alertEntities(t, now, raw)
		if len(latest) != 1 || latest[0].GetId() != first[0].GetId() {
			t.Fatalf("latest entities = %v", latest)
		}
		alert := latest[0].GetAlert()
		if alert.GetEffect() != gtfs.Alert_SIGNIFICANT_DELAYS {
			t.Errorf("latest effect = %v", alert.Effect)
		}
		assertSelectors(t, alert, []string{"route:ATW", "route:RED"})
		var source panynjAlert
		if err := json.Unmarshal(updates[0], &source); err != nil {
			t.Fatal(err)
		}
		if alert.GetHeaderText().GetTranslation()[0].GetText() != source.Subject ||
			alert.GetDescriptionText().GetTranslation()[0].GetText() != source.Message {
			t.Error("agency text changed")
		}
		periods := alert.GetActivePeriod()
		if len(periods) != 1 || periods[0].GetStart() != 1797131615 || periods[0].End != nil {
			t.Errorf("visibility periods = %v", periods)
		}
	}
	if entities := alertEntities(t, now, alertFixture(t, "resolved")); len(entities) != 0 {
		t.Fatalf("resolved incident still present: %v", entities)
	}
	if entities := alertEntities(t, now, alertFixture(t, "empty")); len(entities) != 0 {
		t.Fatalf("empty result = %v", entities)
	}
}

func TestPanynjAlertScope(t *testing.T) {
	now := time.UnixMilli(1797131900000)
	for _, tc := range []struct {
		name, subject, message string
		want                   []string
	}{
		{"all routes", "Service alert", "Systemwide delays affect all PATH lines.", []string{"agency:151"}},
		{"systemwide cause only", "Signal problem", "NWK-WTC suspended. Signal staff are assessing a systemwide problem.", []string{"route:RED"}},
		{"full names", "Service alert", "Journal Square to 33rd Street via Hoboken service changes.", []string{"route:ATW"}},
		{"no via", "Service alert", "JSQ-33 and HOB–WTC delayed.", []string{"route:GRE", "route:YEL"}},
		{"alternate suffix", "Service alert", "NWK-WTC suspended, HOB-33 available as alternate service.", []string{"route:RED"}},
		{"multiple alternates", "Service alert", "NWK-WTC suspended, HOB-33, HOB-WTC available as alternate service.", []string{"route:RED"}},
		{"alternate travel direction", "Service alert", "Service suspended on NWK-WTC, travel via HOB-33.", []string{"route:RED"}},
		{"alternate normal service", "Service alert", "NWK-WTC suspended. HOB-33 is operating normally.", []string{"route:RED"}},
		{"normal service in same sentence", "Service alert", "Service suspended on NWK-WTC, HOB-33 is operating normally.", []string{"route:RED"}},
		{"alternate introductory phrase", "Service alert", "NWK-WTC suspended. As an alternative, HOB-33 operates every 10 minutes.", []string{"route:RED"}},
		{"cross honor", "Service alert", "NWK-WTC delayed. NJT is cross-honoring for HOB-33.", []string{"route:RED"}},
		{"alternate section", "Service alert", "NWK-WTC delayed.\nAlternate Travel:\nHOB-33 operates every 10 minutes.", []string{"route:RED"}},
		{"independent disruption", "Service alert", "NWK-WTC delayed. Use HOB-33 as alternate service, but HOB-33 is also delayed.", []string{"route:BLU", "route:RED"}},
		{"subject fallback", "NWK-WTC advisory", "Trains are experiencing delays. Use HOB-33 as alternate service.", []string{"route:RED"}},
		{"station track", "Track change", "All service at Newport temporarily runs from the JSQ-bound track.", []string{"stop:place_NEW"}},
		{"station alternative", "Accessibility", "The 23rd Street station elevator is out of service. Please use 33rd St station instead.", []string{"stop:place_23S"}},
		{"unclear impact", "PATH Alert", "Disruption reported. NJT is cross honoring at HOB-33.", nil},
		{"open resolution", "NWK-WTC delays", "NWK-WTC is resuming normal service. The earlier issue has been resolved.", nil},
		{"pending resolution", "NWK-WTC advisory", "NWK-WTC trains will bypass Harrison until the signal issue is resolved.", []string{"route:RED"}},
		{"residual delays", "Update", "The earlier issue has been resolved. NWK-WTC is operating with residual delays.", []string{"route:RED"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := json.Marshal([]panynjAlert{{
				MessageID: "10", Subject: tc.subject, Message: tc.message,
				State: "Open", SentDate: "/Date(1797131615088)/",
			}})
			if err != nil {
				t.Fatal(err)
			}
			entities := alertEntities(t, now, data)
			if tc.want == nil {
				if len(entities) != 0 {
					t.Fatalf("unexpected alert: %v", entities)
				}
				return
			}
			if len(entities) != 1 || entities[0].GetId() != "panynj-message-10" {
				t.Fatalf("entities = %v", entities)
			}
			assertSelectors(t, entities[0].GetAlert(), tc.want)
		})
	}
	data := []byte(`[{"messageid":1,"Subject":"Advisory","SentMessage":"NWK-WTC experiencing delays; allow extra travel time.","state":"Open","sentdate2":"/Date(1797131615088)/"}]`)
	if alert := alertEntities(t, now, data)[0].GetAlert(); alert.Effect != nil {
		t.Errorf("unconfirmed effect = %v", alert.Effect)
	}
}

func TestPanynjAlertAdvisoryWindows(t *testing.T) {
	at := func(month time.Month, day, hour, minute int) time.Time {
		return time.Date(2026, month, day, hour, minute, 0, 0, pathLocalTime)
	}
	data := alertFixture(t, "advisories")
	now := at(time.December, 12, 22, 1)
	byID := make(map[string]*gtfs.Alert)
	for _, entity := range alertEntities(t, now, data) {
		byID[entity.GetId()] = entity.GetAlert()
	}
	nightly := byID["panynj-ebid-2897111670855541"]
	assertSelectors(t, nightly, []string{"stop:place_09S", "stop:place_23S"})
	assertPeriods(t, nightly, [2]time.Time{at(time.December, 12, 23, 59), at(time.December, 13, 5, 0)})
	red := byID["panynj-ebid-772-RED"]
	assertSelectors(t, red, []string{"route:RED"})
	assertPeriods(t, red, [2]time.Time{at(time.December, 12, 8, 15), at(time.December, 12, 22, 45)},
		[2]time.Time{at(time.December, 13, 6, 35), at(time.December, 13, 22, 45)})
	for _, route := range []string{"BLU", "GRE", "YEL"} {
		alert := byID["panynj-ebid-772-"+route]
		assertSelectors(t, alert, []string{"route:" + route})
		assertPeriods(t, alert, [2]time.Time{at(time.December, 13, 10, 0), at(time.December, 13, 20, 0)})
	}
	dated := byID["panynj-ebid-773"]
	assertSelectors(t, dated, []string{"stop:place_JSQ"})
	assertPeriods(t, dated, [2]time.Time{at(time.December, 18, 23, 59), at(time.December, 19, 5, 0)})

	for _, entity := range alertEntities(t, at(time.December, 13, 5, 0), data) {
		if entity.GetId() == "panynj-ebid-2897111670855541" {
			t.Error("expired nightly reminder still present")
		}
	}
	if entities := alertEntities(t, at(time.December, 20, 0, 0), data); len(entities) != 0 {
		t.Fatalf("expired advisory entities = %v", entities)
	}

	for _, tc := range []struct {
		day  time.Time
		want time.Duration
	}{
		{at(time.March, 7, 22, 0), 4*time.Hour + time.Minute},
		{at(time.October, 31, 22, 0), 6*time.Hour + time.Minute},
	} {
		period := panynjAdvisoryPeriod(tc.day, "", "Stations close every night from about 11:59 PM to 5:00 AM.")
		if got := time.Duration(period.GetEnd()-period.GetStart()) * time.Second; got != tc.want {
			t.Errorf("night beginning %s lasted %s, want %s", tc.day, got, tc.want)
		}
	}
	ambiguous := panynjAdvisoryPeriod(at(time.October, 31, 22, 0), "", "Stations close every night from 11:59 PM to 1:30 AM.")
	if ambiguous != nil {
		t.Errorf("ambiguous end was assigned: %v", ambiguous)
	}
}

func TestPanynjAlertsAvailability(t *testing.T) {
	clk := clock.NewMock()
	clk.Set(time.UnixMilli(1797131900000))
	feed := &PanynjAlerts{clock: clk}
	status, payload := http.StatusOK, alertFixture(t, "updates")
	client := alertHTTPClient(func() (int, []byte) { return status, payload })
	capture := func(code int) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		feed.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/gtfsrt/panynj/alerts", nil))
		if w.Code != code || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("alerts response status=%d headers=%v, want status %d", w.Code, w.Header(), code)
		}
		return w
	}
	refresh := func() error {
		return feed.refresh(context.Background(), client, panynjAlertsURL)
	}
	capture(http.StatusServiceUnavailable)
	if err := refresh(); err != nil {
		t.Fatal(err)
	}
	initial := capture(http.StatusOK)
	snapshot := decodeTestAlertFeed(t, initial)
	if len(snapshot.GetEntity()) != 1 || snapshot.GetHeader().GetTimestamp() != uint64(clk.Now().Unix()) {
		t.Fatalf("initial snapshot = %v", snapshot)
	}
	clk.Add(time.Minute)

	for _, response := range []struct {
		status int
		body   []byte
	}{
		{http.StatusTooManyRequests, alertFixture(t, "empty")},
		{http.StatusOK, alertFixture(t, "malformed")},
		{http.StatusOK, []byte(`<!DOCTYPE html>`)},
		{http.StatusOK, []byte(`[{"ebid":5}]`)},
		{http.StatusOK, []byte(`[null]`)},
		{http.StatusOK, []byte(`[]{}`)},
		{http.StatusOK, bytes.Repeat([]byte{' '}, panynjAlertsMaxBytes+1)},
	} {
		status, payload = response.status, response.body
		if err := refresh(); err == nil {
			t.Fatal("bad response succeeded")
		}
		if got := capture(http.StatusOK); !bytes.Equal(initial.Body.Bytes(), got.Body.Bytes()) {
			t.Fatal("bad poll changed the snapshot")
		}
	}
	clk.Add(4*time.Minute - time.Second)
	capture(http.StatusOK)
	clk.Add(time.Second)
	capture(http.StatusServiceUnavailable)

	status, payload = http.StatusOK, alertFixture(t, "empty")
	if err := refresh(); err != nil {
		t.Fatal(err)
	}
	empty := decodeTestAlertFeed(t, capture(http.StatusOK))
	if len(empty.GetEntity()) != 0 || empty.GetHeader().GetTimestamp() != uint64(clk.Now().Unix()) {
		t.Fatalf("empty snapshot = %v", empty)
	}
}

func TestPanynjAlertsPollsAtStartupAndEveryMinute(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	polls := make(chan struct{}, 4)
	client := alertHTTPClient(func() (int, []byte) {
		polls <- struct{}{}
		return http.StatusOK, []byte("[]")
	})
	clk := clock.NewMock()
	clk.Set(time.Unix(1800000000, 0))
	startPanynjAlerts(ctx, client, panynjAlertsURL, clk)
	waitForPoll := func() {
		t.Helper()
		select {
		case <-polls:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for alerts poll")
		}
	}
	waitForPoll()
	clk.Add(time.Minute - time.Second)
	select {
	case <-polls:
		t.Fatal("poll before the minute elapsed")
	default:
	}
	clk.Add(time.Second)
	waitForPoll()
}

func alertFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile("mock_data/panynj_alerts_" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func alertEntities(t *testing.T, now time.Time, data []byte) []*gtfs.FeedEntity {
	t.Helper()
	latest, err := decodePanynjAlerts(data)
	if err != nil {
		t.Fatal(err)
	}
	return buildPanynjAlerts(now, latest).GetEntity()
}

func assertSelectors(t *testing.T, alert *gtfs.Alert, want []string) {
	t.Helper()
	var got []string
	for _, sel := range alert.GetInformedEntity() {
		switch {
		case sel.GetAgencyId() != "":
			got = append(got, "agency:"+sel.GetAgencyId())
		case sel.GetRouteId() != "":
			got = append(got, "route:"+sel.GetRouteId())
		case sel.GetStopId() != "":
			got = append(got, "stop:"+sel.GetStopId())
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("selectors = %v, want %v", got, want)
	}
}

func assertPeriods(t *testing.T, alert *gtfs.Alert, want ...[2]time.Time) {
	t.Helper()
	periods := alert.GetActivePeriod()
	if len(periods) != len(want) {
		t.Fatalf("periods = %v, want %v", periods, want)
	}
	for i, period := range periods {
		if period.GetStart() != uint64(want[i][0].Unix()) || period.GetEnd() != uint64(want[i][1].Unix()) {
			t.Errorf("period %d = %s to %s, want %v", i, time.Unix(int64(period.GetStart()), 0), time.Unix(int64(period.GetEnd()), 0), want[i])
		}
	}
}

type alertRoundTripper func(*http.Request) (*http.Response, error)

func (fn alertRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func alertHTTPClient(response func() (int, []byte)) *http.Client {
	return &http.Client{Transport: alertRoundTripper(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodGet || req.URL.String() != panynjAlertsURL {
			return nil, fmt.Errorf("unexpected alerts request: %s %s", req.Method, req.URL)
		}
		status, data := response()
		return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(data))}, nil
	})}
}

func decodeTestAlertFeed(t *testing.T, response *httptest.ResponseRecorder) *gtfs.FeedMessage {
	t.Helper()
	if contentType := response.Header().Get("Content-Type"); !strings.EqualFold(contentType, "application/x-protobuf") {
		t.Fatalf("unexpected content type %q", contentType)
	}
	var msg gtfs.FeedMessage
	if err := proto.Unmarshal(response.Body.Bytes(), &msg); err != nil {
		t.Fatal(err)
	}
	if h := msg.GetHeader(); h.GetGtfsRealtimeVersion() != "2.0" || h.GetIncrementality() != gtfs.FeedHeader_FULL_DATASET {
		t.Fatalf("unexpected header %v", h)
	}
	return &msg
}
