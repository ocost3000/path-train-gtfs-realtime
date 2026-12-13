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
	"strings"
	"testing"
	"time"

	"github.com/benbjohnson/clock"
	gtfs "github.com/jamespfennell/path-train-gtfs-realtime/proto/gtfsrt"
)

func TestPanynjAlertsTransiter(t *testing.T) {
	admin, public := os.Getenv("PATH_ALERTS_TRANSITER_ADMIN"), os.Getenv("PATH_ALERTS_TRANSITER_PUBLIC")
	if admin == "" && public == "" {
		t.Skip("set PATH_ALERTS_TRANSITER_ADMIN and PATH_ALERTS_TRANSITER_PUBLIC for the Transiter v1.0.0 integration test")
	}
	if admin == "" || public == "" {
		t.Fatal("both Transiter URLs are required")
	}
	admin, public = strings.TrimRight(admin, "/"), strings.TrimRight(public, "/")
	client := &http.Client{Timeout: 5 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	ctx := context.Background()
	now := time.Now()
	clk := clock.NewMock()
	clk.Set(now)
	alerts := &PanynjAlerts{clock: clk}

	var source []panynjAlert
	if err := json.Unmarshal(alertFixture(t, "updates"), &source); err != nil {
		t.Fatal(err)
	}
	source[0].SentDate = fmt.Sprintf("/Date(%d)/", now.Add(-time.Minute).UnixMilli())
	source[1].SentDate = fmt.Sprintf("/Date(%d)/", now.Add(-2*time.Minute).UnixMilli())
	status := http.StatusOK
	var payload []byte
	upstream := alertHTTPClient(func() (int, []byte) { return status, payload })
	refresh := func(records []panynjAlert) {
		t.Helper()
		var err error
		payload, err = json.Marshal(records)
		if err != nil {
			t.Fatal(err)
		}
		if err := alerts.refresh(ctx, upstream, panynjAlertsURL); err != nil {
			t.Fatal(err)
		}
	}
	refresh(source[1:])

	arrivals := &Feed{}
	prediction := &gtfs.FeedMessage{
		Header: &gtfs.FeedHeader{GtfsRealtimeVersion: ptr("2.0"), Timestamp: ptr(uint64(now.Unix()))},
		Entity: []*gtfs.FeedEntity{{
			Id: ptr("fixture-arrival"),
			TripUpdate: &gtfs.TripUpdate{
				Trip: &gtfs.TripDescriptor{TripId: ptr("fixture-arrival"), RouteId: ptr("RED"), DirectionId: ptr(uint32(0))},
				StopTimeUpdate: []*gtfs.TripUpdate_StopTimeUpdate{{
					StopId:  ptr("place_WTC"),
					Arrival: &gtfs.TripUpdate_StopTimeEvent{Time: ptr(now.Add(3 * time.Minute).Unix())},
				}},
			},
		}},
	}
	arrivals.set(nil, marshalFeed(prediction), 0)
	schedule := &PanynjSchedule{data: transiterAlertSchedule(t, now)}
	mux := http.NewServeMux()
	mux.Handle("/gtfsstatic/panynj.zip", schedule)
	mux.Handle("/gtfsrt/panynj", schedule.RealtimeHandler(arrivals))
	mux.Handle("/gtfsrt/panynj/alerts", alerts)
	feedServer := httptest.NewServer(mux)
	t.Cleanup(feedServer.Close)

	request := func(method, url string, payload []byte, reply any) {
		t.Helper()
		if err := transiterAlertRequest(client, method, url, payload, reply); err != nil {
			t.Fatal(err)
		}
	}

	var version struct {
		Transiter struct{ Version string }
	}
	request(http.MethodGet, public+"/", nil, &version)
	if version.Transiter.Version != "1.0.0" {
		t.Fatalf("Transiter version = %q, want 1.0.0", version.Transiter.Version)
	}

	config, err := os.ReadFile("transiter/us-ny-path.yaml")
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(map[string]any{
		"installOnly": true,
		"yamlConfig": map[string]any{
			"content":      string(config),
			"isTemplate":   true,
			"templateArgs": map[string]string{"path_feed_url": feedServer.URL},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	systemPath := fmt.Sprintf("/systems/us-ny-path-alerts-test-%d", now.UnixNano())
	request(http.MethodPut, admin+systemPath, body, nil)
	t.Cleanup(func() {
		if err := transiterAlertRequest(client, http.MethodDelete, admin+systemPath, nil, nil); err != nil {
			t.Error(err)
		}
	})
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		var reply struct{ Status, StatusMessage string }
		if err := transiterAlertRequest(client, http.MethodGet, public+systemPath, nil, &reply); err == nil && reply.Status == "ACTIVE" {
			break
		}
		if time.Now().After(deadline) || strings.Contains(reply.Status, "FAILED") {
			t.Fatalf("Transiter system status = %+v", reply)
		}
	}

	update := func(feed, wantStatus string, wantHTTP int) {
		t.Helper()
		var reply struct {
			FeedUpdate struct {
				Status                 string
				DownloadHttpStatusCode int
				ErrorMessage           string
			}
		}
		request(http.MethodPost, admin+systemPath+"/feeds/"+feed+"?force=true", nil, &reply)
		if got := reply.FeedUpdate; got.Status != wantStatus || got.DownloadHttpStatusCode != wantHTTP {
			t.Fatalf("Transiter %s update = %+v, want %s (HTTP %d)", feed, got, wantStatus, wantHTTP)
		}
	}
	assertRoute := func(id string, hasAlert bool) {
		t.Helper()
		var reply struct{ Alerts []struct{ ID string } }
		request(http.MethodGet, public+systemPath+"/routes/"+id, nil, &reply)
		if !hasAlert && len(reply.Alerts) == 0 {
			return
		}
		if !hasAlert || len(reply.Alerts) != 1 || reply.Alerts[0].ID != testIncident {
			t.Fatalf("route %s alerts = %+v, want fixture alert present=%t", id, reply.Alerts, hasAlert)
		}
	}
	assertText := func(want panynjAlert) {
		t.Helper()
		var reply struct{ Header, Description []struct{ Text string } }
		request(http.MethodGet, public+systemPath+"/alerts/"+testIncident, nil, &reply)
		if len(reply.Header) != 1 || reply.Header[0].Text != want.Subject ||
			len(reply.Description) != 1 || reply.Description[0].Text != want.Message {
			t.Fatalf("Transiter alert text = %+v", reply)
		}
	}

	update("gtfsrealtime", "UPDATED", http.StatusOK)
	update("alerts", "UPDATED", http.StatusOK)
	assertRoute("RED", true)
	assertRoute("ATW", false)
	assertRoute("BLU", false)
	assertText(source[1])

	clk.Add(time.Minute)
	refresh(source)
	update("alerts", "UPDATED", http.StatusOK)
	assertRoute("RED", true)
	assertRoute("ATW", true)
	assertRoute("BLU", false)
	assertText(source[0])

	status = http.StatusBadGateway
	clk.Add(panynjAlertsMaxAge)
	if err := alerts.refresh(ctx, upstream, panynjAlertsURL); err == nil {
		t.Fatal("upstream failure was accepted")
	}
	update("alerts", "FAILED_DOWNLOAD_ERROR", http.StatusServiceUnavailable)
	assertRoute("RED", true)

	status = http.StatusOK
	refresh([]panynjAlert{})
	update("alerts", "UPDATED", http.StatusOK)
	assertRoute("RED", false)
	assertRoute("ATW", false)
	var stop struct{ StopTimes []json.RawMessage }
	request(http.MethodGet, public+systemPath+"/stops/place_WTC", nil, &stop)
	if len(stop.StopTimes) != 1 {
		t.Fatalf("station arrivals after empty alert update = %d, want 1", len(stop.StopTimes))
	}
}

func transiterAlertRequest(client *http.Client, method, url string, body []byte, reply any) error {
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("%s %s returned %s: %s", method, url, resp.Status, data)
	}
	if reply == nil {
		_, err := io.Copy(io.Discard, resp.Body)
		return err
	}
	return json.NewDecoder(resp.Body).Decode(reply)
}

func transiterAlertSchedule(t *testing.T, now time.Time) []byte {
	t.Helper()
	date := now.In(pathLocalTime).Format("20060102")
	files := map[string]string{
		"agency.txt":         "agency_id,agency_name,agency_url,agency_timezone\n151,PATH,https://panynj.gov,America/New_York\n",
		"routes.txt":         "route_id,agency_id,route_short_name,route_type\nRED,151,RED,1\nBLU,151,BLU,1\nATW,151,ATW,1\n",
		"stops.txt":          "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\nplace_WTC,World Trade Center,40.71,-74.01,1,\n781747,Platform WTC,40.71,-74.01,0,place_WTC\nplace_NWK,Newark,40.73,-74.16,1,\n781718,Platform NWK,40.73,-74.16,0,place_NWK\n",
		"trips.txt":          "route_id,service_id,trip_id,direction_id\nRED,day,scheduled-red,0\nBLU,day,scheduled-blu,0\nATW,day,scheduled-atw,0\n",
		"calendar_dates.txt": "service_id,date,exception_type\nday," + date + ",1\n",
		"stop_times.txt":     "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n",
	}
	for _, trip := range []string{"scheduled-red", "scheduled-blu", "scheduled-atw"} {
		files["stop_times.txt"] += trip + ",12:00:00,12:00:00,781718,1\n" + trip + ",12:30:00,12:30:00,781747,2\n"
	}
	return fixtureZip(t, files)
}
