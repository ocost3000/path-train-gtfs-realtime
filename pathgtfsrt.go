// Package pathgtfsrt contains a GTFS realtime feed generator for the PATH train.
package pathgtfsrt

import (
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/benbjohnson/clock"
	gtfs "github.com/jamespfennell/path-train-gtfs-realtime/proto/gtfsrt"
	sourceapi "github.com/jamespfennell/path-train-gtfs-realtime/proto/sourceapi"
	"google.golang.org/protobuf/proto"
)

// Set via flags on Go build
var BuildNumber string

// Train contains data about a PATH train at a specific station.
type Train *sourceapi.GetUpcomingTrainsResponse_UpcomingTrain

// SourceClient describes the methods that the feed generator requires from the source API in order to build the feed.
type SourceClient interface {
	// Return a map from source API station code to GTFS static stop ID
	GetStationToStopId(context.Context) (map[sourceapi.Station]string, error)
	// Return a map from source API route code to GTFS static route ID
	GetRouteToRouteId(context.Context) (map[sourceapi.Route]string, error)
	// List all upcoming trains at a station
	GetTrainsAtStation(context.Context, sourceapi.Station) ([]Train, error)
}

// Feed periodically generates GTFS Realtime data for the PATH train and makes
// it available through the `Get` method.
//
// Feed also satisfies the http.Handler interface, and simply responds to all requests with the most recent
// GTFS realtime data.
type Feed struct {
	gtfs          []byte
	panynjGTFS    []byte
	panynjSkipped uint64
	mutex         sync.RWMutex
}

// UpdateCallback is the type of callback that the feed runs after each update.
//
// The first argument is the GTFS realtime message that was just built.
// The second argument is the list of all errors that occured when getting realtime data
// from the source API.
type UpdateCallback func(msg *gtfs.FeedMessage, requestErrs []error)

// NewFeed creates a new feed.
//
// This function gets static and realtime data from the source API and creates the
// first version of the GTFS realtime feed before returning.
// It then, in the background, periodically updates the realtime data following the provided
// update period.
//
// After each update, including the first synchronous update, the provided callback is invoked.
func NewFeed(ctx context.Context, clock clock.Clock, updatePeriod time.Duration, sourceClient SourceClient, callback UpdateCallback) (*Feed, error) {
	f := Feed{}
	fmt.Println("Starting up")
	staticData, err := getStaticData(ctx, sourceClient)
	if err != nil {
		return nil, err
	}
	panynjData := staticData
	panynjData.routeToRouteId = panynjRouteIDs
	panynjData.stationToStopId = make(map[sourceapi.Station]string, len(panynjStations))
	for station, entry := range panynjStations {
		panynjData.stationToStopId[station] = entry.id
	}
	realtimeData := map[sourceapi.Station][]Train{}

	updateFunc := func() []error {
		fmt.Println("Updating GTFS Realtime feed.")
		requestErrs, skipped := updateRealtimeData(ctx, realtimeData, sourceClient, staticData, panynjData)
		now := clock.Now()
		feedMessage := buildGtfsRealtimeFeedMessage(now, staticData, realtimeData, 1)
		panynjMessage := buildGtfsRealtimeFeedMessage(now, panynjData, realtimeData, 0)
		f.set(marshalFeed(feedMessage), marshalFeed(panynjMessage), skipped)
		callback(feedMessage, requestErrs)
		fmt.Println("Finished updating")
		return requestErrs
	}

	errs := updateFunc()
	if len(errs) > 0 {
		return nil, fmt.Errorf("failed to initialize realtime data: %v", errs)
	}
	// We ensure the ticker is constructed before the function is returned; otherwise,
	// there is a race condition between initializing the ticker and incrementing the
	// time in the unit testing which results in a deadlock.
	ticker := clock.Ticker(updatePeriod)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				updateFunc()
			}
		}
	}()
	return &f, nil
}

// Get returns the most recent GTFS realtime data.
func (f *Feed) Get() []byte {
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	return f.gtfs
}

// PanynjSkippedPredictions returns the cumulative number of predictions
// skipped by the PANYNJ feed because their route or station was unknown.
func (f *Feed) PanynjSkippedPredictions() uint64 {
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	return f.panynjSkipped
}

func (f *Feed) getPanynj() []byte {
	f.mutex.RLock()
	defer f.mutex.RUnlock()
	return f.panynjGTFS
}

func (f *Feed) set(legacy, panynj []byte, skipped int) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.gtfs = legacy
	f.panynjGTFS = panynj
	f.panynjSkipped += uint64(skipped)
}

func marshalFeed(message *gtfs.FeedMessage) []byte {
	out, err := proto.Marshal(message)
	if err != nil {
		panic(fmt.Sprintf("failed to generate realtime protobuf file: %s", err))
	}
	return out
}

// ServeHTTP responds to all requests with the most recent GTFS realtime data.
func (f *Feed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_, err := w.Write(f.Get())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// A container for the static data retrieved at the start.
type staticData struct {
	stations        []sourceapi.Station
	stationToStopId map[sourceapi.Station]string
	routeToRouteId  map[sourceapi.Route]string
}

// Gets static data from the source API.
func getStaticData(ctx context.Context, sourceClient SourceClient) (staticData, error) {
	var s staticData
	var err error
	s.routeToRouteId, err = sourceClient.GetRouteToRouteId(ctx)
	if err != nil {
		return staticData{}, err
	}
	s.stationToStopId, err = sourceClient.GetStationToStopId(ctx)
	if err != nil {
		return staticData{}, err
	}
	for station := range s.stationToStopId {
		s.stations = append(s.stations, station)
	}
	sort.Slice(s.stations, func(i, j int) bool {
		return s.stations[i] < s.stations[j]
	})
	return s, nil
}

type stationTrains struct {
	trains []Train
	err    error
}

// The Port Authority API returns every station in one response, including any
// new stations we cannot poll by ID. Other clients fetch each station separately.
type batchSourceClient interface {
	getAllTrains() (map[sourceapi.Station]stationTrains, int, error)
}

func pollStations(ctx context.Context, client SourceClient, stations []sourceapi.Station) (map[sourceapi.Station]stationTrains, int, error) {
	if batch, ok := client.(batchSourceClient); ok {
		return batch.getAllTrains()
	}
	type result struct {
		station sourceapi.Station
		stationTrains
	}
	results := make(chan result, len(stations))
	for _, station := range stations {
		station := station
		go func() {
			trains, err := client.GetTrainsAtStation(ctx, station)
			results <- result{station, stationTrains{trains, err}}
		}()
	}
	byStation := make(map[sourceapi.Station]stationTrains, len(stations))
	for range stations {
		r := <-results
		byStation[r.station] = r.stationTrains
	}
	return byStation, 0, nil
}

// Keep the previous predictions for stations whose requests failed.
func updateRealtimeData(ctx context.Context, data map[sourceapi.Station][]Train, client SourceClient, legacyData, panynjData staticData) ([]error, int) {
	results, skipped, batchErr := pollStations(ctx, client, legacyData.stations)
	var errs []error
	for _, station := range legacyData.stations {
		result := results[station]
		if batchErr != nil {
			result.err = batchErr
		}
		if result.err != nil {
			errs = append(errs, result.err)
			fmt.Println("There was an error when retrieving data for station", legacyData.stationToStopId[station])
			continue
		}
		data[station] = result.trains
		_, knownStation := panynjData.stationToStopId[station]
		for _, train := range result.trains {
			if train == nil {
				continue
			}
			_, knownRoute := panynjData.routeToRouteId[train.Route]
			if !knownStation || !knownRoute {
				skipped++
			}
		}
	}
	return errs, skipped
}

// Build a GTFS Realtime message from a snapshot of the current data.
func buildGtfsRealtimeFeedMessage(now time.Time, staticData staticData, realtimeData map[sourceapi.Station][]Train, directionToNY uint32) *gtfs.FeedMessage {
	var entities []*gtfs.FeedEntity
	for _, apiStationId := range staticData.stations {
		trains := realtimeData[apiStationId]
		stopID, knownStation := staticData.stationToStopId[apiStationId]
		if !knownStation {
			continue
		}
		for _, train := range trains {
			if train == nil {
				continue
			}
			routeID, ok := staticData.routeToRouteId[train.Route]
			if !ok {
				continue
			}
			if train.Direction != sourceapi.Direction_TO_NJ && train.Direction != sourceapi.Direction_TO_NY {
				continue
			}
			if train.ProjectedArrival == nil {
				continue
			}
			if train.LastUpdated == nil {
				continue
			}
			directionID := directionToNY
			if train.Direction == sourceapi.Direction_TO_NJ {
				directionID = 1 - directionToNY
			}
			update := &gtfs.TripUpdate{
				Trip: &gtfs.TripDescriptor{
					RouteId:     &routeID,
					DirectionId: &directionID,
				},
				StopTimeUpdate: []*gtfs.TripUpdate_StopTimeUpdate{
					{
						StopId: &stopID,
						Arrival: &gtfs.TripUpdate_StopTimeEvent{
							Time: ptr(train.ProjectedArrival.Seconds),
						},
					},
				},
				Timestamp: ptr(uint64(train.LastUpdated.Seconds)),
			}
			b, err := json.Marshal(update)
			if err != nil {
				panic(err)
			}
			update.Trip.TripId = ptr(fmt.Sprintf("%x", md5.Sum(b)))
			entities = append(entities, &gtfs.FeedEntity{
				Id:         update.Trip.TripId,
				TripUpdate: update,
			})
		}
	}
	return &gtfs.FeedMessage{
		Header: &gtfs.FeedHeader{
			GtfsRealtimeVersion: ptr("0.2"),
			Incrementality:      gtfs.FeedHeader_FULL_DATASET.Enum(),
			Timestamp:           ptr(uint64(now.Unix())),
		},
		Entity: entities,
	}
}

func ptr[T any](t T) *T {
	return &t
}
