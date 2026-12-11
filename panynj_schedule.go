package pathgtfsrt

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/benbjohnson/clock"
)

const (
	panynjScheduleURL   = "https://www.panynj.gov/content/dam/path/gtfs/PATH_GTFS.zip"
	panynjRefreshPeriod = time.Hour
)

// PanynjSchedule serves the most recent validated Port Authority GTFS archive.
type PanynjSchedule struct {
	mu   sync.RWMutex
	data []byte
}

// NewPanynjSchedule starts refreshing the official ZIP immediately and hourly.
func NewPanynjSchedule(ctx context.Context, client *http.Client) *PanynjSchedule {
	return startPanynjSchedule(ctx, client, panynjScheduleURL, clock.New())
}

func startPanynjSchedule(ctx context.Context, client *http.Client, url string, clock clock.Clock) *PanynjSchedule {
	schedule := &PanynjSchedule{}
	ticker := clock.Ticker(panynjRefreshPeriod)
	go func() {
		defer ticker.Stop()
		for {
			if err := schedule.refresh(ctx, client, url); err != nil {
				log.Printf("PATH static GTFS refresh failed: %v", err)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return schedule
}

func (s *PanynjSchedule) refresh(ctx context.Context, client *http.Client, url string) error {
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
		return fmt.Errorf("download PATH static GTFS: %s", resp.Status)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	data, err = normalizePanynjSchedule(data)
	if err != nil {
		return fmt.Errorf("validate PATH static GTFS: %w", err)
	}
	s.mu.Lock()
	s.data = data
	s.mu.Unlock()
	return nil
}

func (s *PanynjSchedule) get() []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.data
}

func (s *PanynjSchedule) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	data := s.get()
	if data == nil {
		http.Error(w, "PATH static GTFS is not ready", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/zip")
	w.Write(data)
}

// RealtimeHandler serves the matching realtime feed once the schedule is ready.
func (s *PanynjSchedule) RealtimeHandler(feed *Feed) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.get() == nil {
			http.Error(w, "PATH static GTFS is not ready", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.Write(feed.getPanynj())
	})
}

func normalizePanynjSchedule(data []byte) ([]byte, error) {
	archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	files := make(map[string]*zip.File, len(archive.File))
	for _, file := range archive.File {
		if files[file.Name] != nil {
			return nil, fmt.Errorf("duplicate ZIP entry %q", file.Name)
		}
		files[file.Name] = file
	}
	if files["agency.txt"] == nil {
		return nil, fmt.Errorf("missing agency.txt")
	}

	stops, columns, err := readScheduleCSV(files, "stops.txt", "stop_id")
	if err != nil {
		return nil, err
	}
	if err := normalizeScheduleStops(stops, columns, files); err != nil {
		return nil, err
	}
	if err := validateScheduledRoutes(files); err != nil {
		return nil, err
	}

	var output bytes.Buffer
	writer := zip.NewWriter(&output)
	for _, file := range archive.File {
		if file.Name != "stops.txt" {
			switch file.Name {
			case "routes.txt", "trips.txt", "stop_times.txt":
				// The CSV checks already read these entries through their checksums.
			default:
				if err := validateZipEntry(file); err != nil {
					return nil, err
				}
			}
			if err := writer.Copy(file); err != nil {
				return nil, err
			}
			continue
		}
		header := file.FileHeader
		entry, err := writer.CreateHeader(&header)
		if err != nil {
			return nil, err
		}
		csvWriter := csv.NewWriter(entry)
		if err := csvWriter.WriteAll(stops); err != nil {
			return nil, err
		}
	}
	if err := writer.SetComment(archive.Comment); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return output.Bytes(), nil
}

func validateZipEntry(file *zip.File) error {
	entry, err := file.Open()
	if err != nil {
		return fmt.Errorf("open %s: %w", file.Name, err)
	}
	defer entry.Close()
	if _, err := io.Copy(io.Discard, entry); err != nil {
		return fmt.Errorf("read %s: %w", file.Name, err)
	}
	return nil
}

func readScheduleCSV(files map[string]*zip.File, name string, required ...string) ([][]string, map[string]int, error) {
	file := files[name]
	if file == nil {
		return nil, nil, fmt.Errorf("missing %s", name)
	}
	entry, err := file.Open()
	if err != nil {
		return nil, nil, fmt.Errorf("open %s: %w", name, err)
	}
	defer entry.Close()
	rows, err := csv.NewReader(entry).ReadAll()
	if err != nil {
		return nil, nil, fmt.Errorf("read %s: %w", name, err)
	}
	if len(rows) == 0 {
		return nil, nil, fmt.Errorf("empty %s", name)
	}
	columns := make(map[string]int, len(rows[0]))
	for i, column := range rows[0] {
		if i == 0 {
			column = strings.TrimPrefix(column, "\uFEFF")
		}
		if _, exists := columns[column]; exists {
			return nil, nil, fmt.Errorf("%s has duplicate column %q", name, column)
		}
		columns[column] = i
	}
	for _, column := range required {
		if _, ok := columns[column]; !ok {
			return nil, nil, fmt.Errorf("%s is missing column %q", name, column)
		}
	}
	return rows, columns, nil
}

func normalizeScheduleStops(stops [][]string, columns map[string]int, files map[string]*zip.File) error {
	for _, column := range []string{"location_type", "parent_station"} {
		if _, exists := columns[column]; !exists {
			columns[column] = len(stops[0])
			stops[0] = append(stops[0], column)
			for i := 1; i < len(stops); i++ {
				stops[i] = append(stops[i], "")
			}
		}
	}
	locationType, parentStation := columns["location_type"], columns["parent_station"]
	stopsByID := make(map[string][]string, len(stops)-1)
	for _, row := range stops[1:] {
		id := row[columns["stop_id"]]
		if stopsByID[id] != nil {
			return fmt.Errorf("duplicate stop ID %q", id)
		}
		stopsByID[id] = row
	}

	parents := make(map[string]string)
	for _, station := range panynjStations {
		row := stopsByID[station.id]
		if row == nil {
			return fmt.Errorf("missing physical station %q", station.id)
		}
		if row[parentStation] != "" || (row[locationType] != "" && row[locationType] != "0" && row[locationType] != "1") {
			return fmt.Errorf("conflicting station hierarchy for %q", station.id)
		}
		row[locationType] = "1"
		for _, stopID := range station.scheduledIDs {
			parents[stopID] = station.id
			row := stopsByID[stopID]
			if row == nil {
				continue
			}
			if row[parentStation] != "" && row[parentStation] != station.id {
				return fmt.Errorf("stop %q has conflicting parent %q, expected %q", stopID, row[parentStation], station.id)
			}
			if row[locationType] != "" && row[locationType] != "0" {
				return fmt.Errorf("scheduled stop %q has invalid location type %q", stopID, row[locationType])
			}
			row[parentStation] = station.id
		}
	}
	stopTimes, stopTimeCols, err := readScheduleCSV(files, "stop_times.txt", "stop_id")
	if err != nil {
		return err
	}
	servedStations := make(map[string]bool, len(panynjStations))
	for _, row := range stopTimes[1:] {
		stopID := row[stopTimeCols["stop_id"]]
		parent, recognized := parents[stopID]
		if !recognized || stopsByID[stopID] == nil {
			return fmt.Errorf("unrecognized scheduled stop %q", stopID)
		}
		servedStations[parent] = true
	}
	for _, station := range panynjStations {
		if !servedStations[station.id] {
			return fmt.Errorf("no scheduled stops for physical station %q", station.id)
		}
	}
	return nil
}

func validateScheduledRoutes(files map[string]*zip.File) error {
	routes, columns, err := readScheduleCSV(files, "routes.txt", "route_id")
	if err != nil {
		return err
	}
	routeIDs := make(map[string]bool, len(routes)-1)
	for _, row := range routes[1:] {
		routeIDs[row[columns["route_id"]]] = true
	}
	trips, tripColumns, err := readScheduleCSV(files, "trips.txt", "route_id")
	if err != nil {
		return err
	}
	routesWithTrips := make(map[string]bool)
	for _, row := range trips[1:] {
		routeID := row[tripColumns["route_id"]]
		if !routeIDs[routeID] {
			return fmt.Errorf("trip references unknown route %q", routeID)
		}
		routesWithTrips[routeID] = true
	}
	for _, routeID := range panynjRouteIDs {
		if !routeIDs[routeID] {
			return fmt.Errorf("missing route %q", routeID)
		}
		if !routesWithTrips[routeID] {
			return fmt.Errorf("no scheduled trips for route %q", routeID)
		}
	}
	return nil
}
