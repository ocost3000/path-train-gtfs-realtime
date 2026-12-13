package pathgtfsrt

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/benbjohnson/clock"
	"github.com/google/go-cmp/cmp"
	"github.com/jamespfennell/path-train-gtfs-realtime/proto/gtfsrt"
	sourceapi "github.com/jamespfennell/path-train-gtfs-realtime/proto/sourceapi"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
)

var testPathStations = []struct {
	source       sourceapi.Station
	legacyID     string
	placeID      string
	scheduledIDs []string
}{
	{sourceapi.Station_NEWARK, "26733", "place_NWK", []string{"781718", "781719"}},
	{sourceapi.Station_HARRISON, "26729", "place_HAR", []string{"781720", "781721"}},
	{sourceapi.Station_JOURNAL_SQUARE, "26731", "place_JSQ", []string{"781722", "781723", "781724", "781725"}},
	{sourceapi.Station_GROVE_STREET, "26728", "place_GRV", []string{"781726", "781727"}},
	{sourceapi.Station_EXCHANGE_PLACE, "26727", "place_EXP", []string{"781730", "781731"}},
	{sourceapi.Station_WORLD_TRADE_CENTER, "26734", "place_WTC", []string{"781747", "781750"}},
	{sourceapi.Station_NEWPORT, "26732", "place_NEW", []string{"781728", "781729"}},
	{sourceapi.Station_HOBOKEN, "26730", "place_HOB", []string{"781743", "781744"}},
	{sourceapi.Station_CHRISTOPHER_STREET, "26726", "place_CHR", []string{"781732", "781733"}},
	{sourceapi.Station_NINTH_STREET, "26725", "place_09S", []string{"781734", "781735"}},
	{sourceapi.Station_FOURTEENTH_STREET, "26722", "place_14S", []string{"781736", "781737"}},
	{sourceapi.Station_TWENTY_THIRD_STREET, "26723", "place_23S", []string{"781738", "781739"}},
	{sourceapi.Station_THIRTY_THIRD_STREET, "26724", "place_33S", []string{"781740", "781742"}},
}

func TestFeedBuildsBothOutputsFromOnePoll(t *testing.T) {
	routes := []struct {
		source   sourceapi.Route
		legacyID string
		official string
	}{
		{sourceapi.Route_NWK_WTC, "862", "RED"},
		{sourceapi.Route_HOB_33, "859", "BLU"},
		{sourceapi.Route_HOB_WTC, "860", "GRE"},
		{sourceapi.Route_JSQ_33, "861", "YEL"},
		{sourceapi.Route_JSQ_33_HOB, "1024", "ATW"},
	}
	client := countingSourceClient{mockSourceClient: mockSourceClient{
		stationToStopID: map[sourceapi.Station]string{},
		routeToRouteID:  map[sourceapi.Route]string{sourceapi.Route_NPT_HOB: "legacy-shuttle"},
		stationToTrains: map[sourceapi.Station][]Train{},
	}}
	for _, route := range routes {
		client.routeToRouteID[route.source] = route.legacyID
	}
	var wantLegacy, wantPanynj []*gtfsrt.FeedEntity
	for i, station := range testPathStations {
		route := routes[i%len(routes)]
		client.stationToStopID[station.source] = station.legacyID
		client.stationToTrains[station.source] = []Train{
			sourceTrain(route.source, sourceapi.Direction_TO_NY, 15, 10),
			sourceTrain(route.source, sourceapi.Direction_TO_NJ, 20, 11),
			sourceTrain(route.source, sourceapi.Direction_TO_NY, 25, 10),
		}
		wantLegacy = append(wantLegacy,
			wantFeedEntity(route.legacyID, 1, station.legacyID, 15, 10),
			wantFeedEntity(route.legacyID, 0, station.legacyID, 20, 11),
			wantFeedEntity(route.legacyID, 1, station.legacyID, 25, 10),
		)
		wantPanynj = append(wantPanynj,
			wantFeedEntity(route.official, 0, station.placeID, 15, 10),
			wantFeedEntity(route.official, 1, station.placeID, 20, 11),
			wantFeedEntity(route.official, 0, station.placeID, 25, 10),
		)
	}
	const futureStation = sourceapi.Station(99)
	client.stationToStopID[futureStation] = "legacy-extra-stop"
	client.stationToTrains[futureStation] = []Train{
		sourceTrain(sourceapi.Route_NWK_WTC, sourceapi.Direction_TO_NY, 15, 10),
		sourceTrain(sourceapi.Route_NPT_HOB, sourceapi.Direction_TO_NJ, 20, 11),
	}
	client.stationToTrains[sourceapi.Station_THIRTY_THIRD_STREET] = append(
		client.stationToTrains[sourceapi.Station_THIRTY_THIRD_STREET],
		sourceTrain(sourceapi.Route_NPT_HOB, sourceapi.Direction_TO_NJ, 20, 11),
		sourceTrain(sourceapi.Route_NWK_WTC, sourceapi.Direction_DIRECTION_UNSPECIFIED, 20, 11),
	)
	wantLegacy = append(wantLegacy,
		wantFeedEntity("legacy-shuttle", 0, "26724", 20, 11),
		wantFeedEntity("862", 1, "legacy-extra-stop", 15, 10),
		wantFeedEntity("legacy-shuttle", 0, "legacy-extra-stop", 20, 11),
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := clock.NewMock()
	updated := make(chan struct{}, 1)
	feed, err := NewFeed(ctx, c, 5*time.Second, &client, func(*gtfsrt.FeedMessage, []error) {
		updated <- struct{}{}
	})
	if err != nil {
		t.Fatal(err)
	}
	<-updated
	for cycle := 1; cycle <= 2; cycle++ {
		if got, want := client.requests.Load(), int32(cycle*len(client.stationToStopID)); got != want {
			t.Fatalf("source requests = %d, want %d", got, want)
		}
		if got, want := feed.PanynjSkippedPredictions(), uint64(cycle*3); got != want {
			t.Errorf("skipped predictions = %d, want %d", got, want)
		}
		checkFeedEntities(t, feed.Get(), uint64(c.Now().Unix()), wantLegacy)
		checkFeedEntities(t, feed.getPanynj(), uint64(c.Now().Unix()), wantPanynj)
		if cycle == 1 {
			c.Add(5 * time.Second)
			select {
			case <-updated:
			case <-time.After(time.Second):
				t.Fatal("no realtime update after clock advanced")
			}
		}
	}
}

func TestPanynjSourceCountsUnknownPredictions(t *testing.T) {
	const response = `{"results":[
		{"consideredStation":"WTC","destinations":[{"label":"ToNJ","messages":[
			{"lineColor":"D93A30","secondsToArrival":"90","lastUpdated":"2026-12-10T13:00:00-05:00"},
			{"lineColor":"unknown","secondsToArrival":"120","lastUpdated":"2026-12-10T13:00:00-05:00"}
		]}]},
		{"consideredStation":"unknown","destinations":[{"label":"ToNY","messages":[{},{}]}]}
	]}`
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := clock.NewMock()
	source := &panynjTestHTTPClient{body: response}
	feed, err := NewFeed(ctx, c, 15*time.Second, NewPaNyNjSourceClient(source, c),
		func(*gtfsrt.FeedMessage, []error) {})
	if err != nil {
		t.Fatal(err)
	}
	lastUpdated := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC).Unix()
	want := &gtfsrt.FeedEntity{TripUpdate: &gtfsrt.TripUpdate{
		Trip:      &gtfsrt.TripDescriptor{RouteId: ptr("RED"), DirectionId: ptr(uint32(1))},
		Timestamp: ptr(uint64(lastUpdated)),
		StopTimeUpdate: []*gtfsrt.TripUpdate_StopTimeUpdate{{
			StopId: ptr("place_WTC"), Arrival: &gtfsrt.TripUpdate_StopTimeEvent{Time: ptr(lastUpdated + 90)},
		}},
	}}
	checkFeedEntities(t, feed.getPanynj(), uint64(c.Now().Unix()), []*gtfsrt.FeedEntity{want})
	if got := feed.PanynjSkippedPredictions(); got != 3 {
		t.Errorf("skipped predictions = %d, want 3", got)
	}
	if source.requests != 1 {
		t.Errorf("source requests = %d, want 1", source.requests)
	}
}

func TestPanynjSourceRouteCodes(t *testing.T) {
	const response = `{"results":[
		{"consideredStation":"CHR","destinations":[{"label":"ToNY","messages":[
			{"lineColor":" #ff9900 , #4d92fb ","headSign":"33rd Street","secondsToArrival":"60","lastUpdated":"2026-12-10T13:00:00-05:00"},
			{"lineColor":"FF9900","headSign":"33rd Street via Hoboken","secondsToArrival":"90","lastUpdated":"2026-12-10T13:00:00-05:00"},
			{"lineColor":"FF9900","headSign":"33rd Street","secondsToArrival":"120","lastUpdated":"2026-12-10T13:00:00-05:00"},
			{"lineColor":"4d92fb","headSign":"33rd Street","secondsToArrival":"150","lastUpdated":"2026-12-10T13:00:00-05:00"},
			{"lineColor":"future-code","headSign":"33rd Street","secondsToArrival":"180","lastUpdated":"2026-12-10T13:00:00-05:00"}
		]}]},
		{"consideredStation":"EXP","destinations":[{"label":"ToNY","messages":[
			{"lineColor":"D93A30","headSign":"World Trade Center","secondsToArrival":"60","lastUpdated":"2026-12-10T13:00:00-05:00"},
			{"lineColor":"65C100","headSign":"World Trade Center","secondsToArrival":"90","lastUpdated":"2026-12-10T13:00:00-05:00"}
		]}]}
	]}`
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := clock.NewMock()
	source := &panynjTestHTTPClient{body: response}
	feed, err := NewFeed(ctx, c, 15*time.Second, NewPaNyNjSourceClient(source, c),
		func(*gtfsrt.FeedMessage, []error) {})
	if err != nil {
		t.Fatal(err)
	}
	var message gtfsrt.FeedMessage
	if err := proto.Unmarshal(feed.getPanynj(), &message); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, entity := range message.GetEntity() {
		got = append(got, entity.GetTripUpdate().GetTrip().GetRouteId())
	}
	if diff := cmp.Diff([]string{"RED", "GRE", "ATW", "ATW", "YEL", "BLU"}, got); diff != "" {
		t.Errorf("wrong route IDs (-want +got):\n%s", diff)
	}
	if got := feed.PanynjSkippedPredictions(); got != 1 {
		t.Errorf("skipped predictions = %d, want 1", got)
	}
}

func TestPanynjSkippedPredictionsOnFailedPoll(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := clock.NewMock()
	station := sourceapi.Station_NEWARK
	client := &mockSourceClient{
		stationToStopID: map[sourceapi.Station]string{station: "26733"},
		routeToRouteID:  map[sourceapi.Route]string{sourceapi.Route_NWK_WTC: "862"},
		stationToTrains: map[sourceapi.Station][]Train{
			station: {
				sourceTrain(sourceapi.Route_NWK_WTC, sourceapi.Direction_TO_NY, 15, 10),
				sourceTrain(sourceapi.Route_NPT_HOB, sourceapi.Direction_TO_NJ, 20, 11),
			},
		},
	}
	updates := make(chan []error, 1)
	feed, err := NewFeed(ctx, c, time.Second, client, func(_ *gtfsrt.FeedMessage, errs []error) {
		updates <- errs
	})
	if err != nil {
		t.Fatal(err)
	}
	<-updates
	delete(client.stationToTrains, station)
	c.Add(time.Second)
	select {
	case errs := <-updates:
		if len(errs) != 1 {
			t.Fatalf("request errors = %v, want one", errs)
		}
	case <-time.After(time.Second):
		t.Fatal("no realtime update after clock advanced")
	}
	if got := feed.PanynjSkippedPredictions(); got != 1 {
		t.Errorf("skipped predictions = %d after a failed poll, want 1", got)
	}
	checkFeedEntities(t, feed.getPanynj(), uint64(c.Now().Unix()), []*gtfsrt.FeedEntity{
		wantFeedEntity("RED", 0, "place_NWK", 15, 10),
	})
}

func checkFeedEntities(t *testing.T, data []byte, timestamp uint64, want []*gtfsrt.FeedEntity) {
	t.Helper()
	var got gtfsrt.FeedMessage
	if err := proto.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.GetHeader().GetTimestamp() != timestamp {
		t.Errorf("header timestamp = %d, want %d", got.GetHeader().GetTimestamp(), timestamp)
	}
	if diff := cmp.Diff(want, got.Entity, protocmp.Transform(),
		protocmp.IgnoreFields(&gtfsrt.FeedEntity{}, "id"),
		protocmp.IgnoreFields(&gtfsrt.TripDescriptor{}, "trip_id")); diff != "" {
		t.Errorf("wrong entities (-want +got)\n%s", diff)
	}
	seen := make(map[string]bool)
	for _, entity := range got.Entity {
		id := entity.GetId()
		if id == "" || id != entity.GetTripUpdate().GetTrip().GetTripId() || seen[id] {
			t.Errorf("missing, inconsistent, or duplicate synthetic trip ID %q", id)
		}
		seen[id] = true
	}
}

type countingSourceClient struct {
	mockSourceClient
	requests atomic.Int32
}

func (c *countingSourceClient) GetTrainsAtStation(ctx context.Context, station sourceapi.Station) ([]Train, error) {
	c.requests.Add(1)
	return c.mockSourceClient.GetTrainsAtStation(ctx, station)
}

type panynjTestHTTPClient struct {
	body     string
	requests int
}

func (c *panynjTestHTTPClient) Get(string) (*http.Response, error) {
	c.requests++
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(c.body))}, nil
}
