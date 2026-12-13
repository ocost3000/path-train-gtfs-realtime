package pathgtfsrt

import (
	"archive/zip"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/benbjohnson/clock"
)

func TestNormalizePanynjSchedule(t *testing.T) {
	files := panynjScheduleFixture()
	data, err := normalizePanynjSchedule(fixtureZip(t, files))
	if err != nil {
		t.Fatal(err)
	}
	archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if len(archive.File) != len(files) || archive.Comment != "PATH schedule" {
		t.Fatal("ZIP entries or archive comment changed")
	}
	entries := make(map[string]*zip.File)
	for _, file := range archive.File {
		entries[file.Name] = file
		if file.Name != "stops.txt" {
			got, err := archive.Open(file.Name)
			if err != nil {
				t.Fatal(err)
			}
			content, err := io.ReadAll(got)
			got.Close()
			if err != nil {
				t.Fatal(err)
			}
			if string(content) != files[file.Name] {
				t.Errorf("%s changed during normalization", file.Name)
			}
		}
	}
	stops, columns, err := readScheduleCSV(entries, "stops.txt", "location_type", "parent_station")
	if err != nil {
		t.Fatal(err)
	}
	if got := len(stops) - 1; got != 42 {
		t.Errorf("stops = %d, want 13 stations, 28 scheduled stops and one other stop", got)
	}
	byID := make(map[string][]string)
	for _, row := range stops[1:] {
		byID[row[columns["stop_id"]]] = row
	}
	for _, station := range testPathStations {
		row := byID[station.placeID]
		if row == nil || row[columns["location_type"]] != "1" || row[columns["parent_station"]] != "" {
			t.Errorf("incorrect physical station %s: %q", station.placeID, row)
		}
		for _, stopID := range station.scheduledIDs {
			row := byID[stopID]
			if row == nil || row[columns["parent_station"]] != station.placeID || row[columns["stop_name"]] != station.placeID+" stop" {
				t.Errorf("incorrect scheduled stop %s with expected parent %s: %q", stopID, station.placeID, row)
			}
		}
	}
	if row := byID["entrance"]; row == nil || row[columns["stop_name"]] != "Entrance, east" ||
		row[columns["location_type"]] != "" || row[columns["parent_station"]] != "" {
		t.Errorf("unrelated stop changed: %q", row)
	}
	if _, err := normalizePanynjSchedule(data); err != nil {
		t.Errorf("normalizing an already linked archive: %v", err)
	}
}

func TestRejectIncompatiblePanynjSchedules(t *testing.T) {
	for _, tc := range []struct {
		name, file, old, new, want string
	}{
		{"unknown scheduled stop", "stop_times.txt", "781747", "999999", "unrecognized scheduled stop"},
		{"missing scheduled stop", "stops.txt", "781747,place_WTC stop\n", "", "unrecognized scheduled stop"},
		{"missing station", "stops.txt", "place_WTC,place_WTC station\n", "", "missing physical station"},
		{"unserved station", "stop_times.txt",
			"ATW-0,12:00:00,781747,2\nATW-1,12:00:00,781750,2\n",
			"ATW-0,12:00:00,781718,2\nATW-1,12:00:00,781719,2\n", "no scheduled stops"},
		{"missing route", "routes.txt", "RED\n", "", "unknown route"},
		{"unserved route", "trips.txt", "RED,ATW-0,0", "ATW,ATW-0,0", "no scheduled trips"},
		{"conflicting parent", "stops.txt", "781747,place_WTC stop\n", "781747,place_WTC stop,place_NWK\n", "conflicting parent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := panynjScheduleFixture()
			if tc.name == "conflicting parent" {
				lines := strings.Split(strings.TrimSuffix(files[tc.file], "\n"), "\n")
				lines[0] += ",parent_station"
				for i := 1; i < len(lines); i++ {
					lines[i] += ","
				}
				files[tc.file] = strings.Join(lines, "\n") + "\n"
				tc.old = "781747,place_WTC stop,\n"
			}
			if !strings.Contains(files[tc.file], tc.old) {
				t.Fatalf("fixture does not contain %q", tc.old)
			}
			files[tc.file] = strings.ReplaceAll(files[tc.file], tc.old, tc.new)
			if _, err := normalizePanynjSchedule(fixtureZip(t, files)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("normalization error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestPanynjScheduleAvailability(t *testing.T) {
	ctx := context.Background()
	schedule := &PanynjSchedule{}
	feed := &Feed{}
	feed.set([]byte("legacy"), []byte("panynj"), 0)
	mux := http.NewServeMux()
	mux.Handle("/gtfsrt", feed)
	mux.Handle("/gtfsrt/panynj", schedule.RealtimeHandler(feed))
	mux.Handle("/gtfsstatic/panynj.zip", schedule)
	path := "/gtfsstatic/panynj.zip"
	assertResponse := func(endpoint string, want int, body []byte) []byte {
		t.Helper()
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, endpoint, nil))
		if rec.Code != want || (body != nil && !bytes.Equal(rec.Body.Bytes(), body)) {
			t.Fatalf("%s returned status %d with %d bytes, want status %d with matching body",
				endpoint, rec.Code, rec.Body.Len(), want)
		}
		return rec.Body.Bytes()
	}
	valid := fixtureZip(t, panynjScheduleFixture())
	var downloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch downloads.Add(1) {
		case 1, 4:
			http.Error(w, "unavailable", http.StatusBadGateway)
		case 2:
			w.Write(valid)
		case 3:
			w.Write([]byte("invalid ZIP"))
		default:
			t.Error("unexpected download")
		}
	}))
	defer server.Close()
	if err := schedule.refresh(ctx, server.Client(), server.URL); err == nil {
		t.Fatal("initial download unexpectedly succeeded")
	}
	assertResponse(path, http.StatusServiceUnavailable, nil)
	assertResponse("/gtfsrt/panynj", http.StatusServiceUnavailable, nil)
	assertResponse("/gtfsrt", http.StatusOK, []byte("legacy"))

	if err := schedule.refresh(ctx, server.Client(), server.URL); err != nil {
		t.Fatal(err)
	}
	original := assertResponse(path, http.StatusOK, nil)
	for i := 0; i < 2; i++ {
		if err := schedule.refresh(ctx, server.Client(), server.URL); err == nil {
			t.Fatal("refresh unexpectedly succeeded")
		}
		assertResponse(path, http.StatusOK, original)
		assertResponse("/gtfsrt/panynj", http.StatusOK, []byte("panynj"))
		assertResponse("/gtfsrt", http.StatusOK, []byte("legacy"))
	}
}

func TestPanynjScheduleRefreshesHourly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := clock.NewMock()
	requests := make(chan struct{}, 2)
	valid := fixtureZip(t, panynjScheduleFixture())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case requests <- struct{}{}:
		default:
			t.Error("unexpected static schedule download")
		}
		w.Write(valid)
	}))
	defer server.Close()
	startPanynjSchedule(ctx, server.Client(), server.URL, c)
	waitForRequest := func() {
		t.Helper()
		select {
		case <-requests:
		case <-time.After(time.Second):
			t.Fatal("no static schedule download")
		}
	}
	waitForRequest()
	c.Add(time.Hour - time.Second)
	select {
	case <-requests:
		t.Fatal("schedule was refreshed before one hour")
	default:
	}
	c.Add(time.Second)
	waitForRequest()
}

func panynjScheduleFixture() map[string]string {
	files := map[string]string{
		"agency.txt":     "agency_id,agency_name,agency_url,agency_timezone\n151,PATH,https://panynj.gov,America/New_York\n",
		"routes.txt":     "route_id\nATW\nBLU\nGRE\nRED\nYEL\n",
		"trips.txt":      "route_id,trip_id,direction_id\nRED,ATW-0,0\nATW,ATW-1,1\nBLU,BLU-0,0\nGRE,GRE-0,0\nYEL,YEL-0,0\n",
		"calendar.txt":   "service_id,monday\nweekday,1\n",
		"other.bin":      "extra entry\x00\xff",
		"stops.txt":      "stop_id,stop_name\nentrance,\"Entrance, east\"\n",
		"stop_times.txt": "trip_id,arrival_time,stop_id,stop_sequence\n",
	}
	for _, station := range testPathStations {
		files["stops.txt"] += fmt.Sprintf("%s,%s station\n", station.placeID, station.placeID)
		for i, id := range station.scheduledIDs {
			files["stops.txt"] += fmt.Sprintf("%s,%s stop\n", id, station.placeID)
			files["stop_times.txt"] += fmt.Sprintf("ATW-%d,12:00:00,%s,2\n", i%2, id)
		}
	}
	return files
}

func fixtureZip(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	writer := zip.NewWriter(&buf)
	if err := writer.SetComment("PATH schedule"); err != nil {
		t.Fatal(err)
	}
	for name, content := range files {
		entry, err := writer.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(entry, content); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}
