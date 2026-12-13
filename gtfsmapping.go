package pathgtfsrt

import (
	sourceapi "github.com/jamespfennell/path-train-gtfs-realtime/proto/sourceapi"
)

// Snaphot from: https://transitfeeds.com/p/port-authority-of-new-york-and-new-jersey/384/latest/stops
var sourceStationToGtfsStopId = map[sourceapi.Station]string{
	sourceapi.Station_FOURTEENTH_STREET:   "26722",
	sourceapi.Station_TWENTY_THIRD_STREET: "26723",
	sourceapi.Station_THIRTY_THIRD_STREET: "26724",
	sourceapi.Station_NINTH_STREET:        "26725",
	sourceapi.Station_CHRISTOPHER_STREET:  "26726",
	sourceapi.Station_EXCHANGE_PLACE:      "26727",
	sourceapi.Station_GROVE_STREET:        "26728",
	sourceapi.Station_HARRISON:            "26729",
	sourceapi.Station_HOBOKEN:             "26730",
	sourceapi.Station_JOURNAL_SQUARE:      "26731",
	sourceapi.Station_NEWPORT:             "26732",
	sourceapi.Station_NEWARK:              "26733",
	sourceapi.Station_WORLD_TRADE_CENTER:  "26734",
}

// Snaphot from: https://transitfeeds.com/p/port-authority-of-new-york-and-new-jersey/384/latest/routes
var sourceRouteToGtfsRouteId = map[sourceapi.Route]string{
	sourceapi.Route_HOB_33:     "859",
	sourceapi.Route_HOB_WTC:    "860",
	sourceapi.Route_JSQ_33:     "861",
	sourceapi.Route_NWK_WTC:    "862",
	sourceapi.Route_JSQ_33_HOB: "1024",
}

// The active Port Authority schedule has no route ID for the source API's
// Newport–Hoboken shuttle (NPT_HOB).
var panynjRouteIDs = map[sourceapi.Route]string{
	sourceapi.Route_NWK_WTC:    "RED",
	sourceapi.Route_HOB_33:     "BLU",
	sourceapi.Route_HOB_WTC:    "GRE",
	sourceapi.Route_JSQ_33:     "YEL",
	sourceapi.Route_JSQ_33_HOB: "ATW",
}

// The official schedule uses numeric stop IDs in stop_times.txt and place IDs
// for the same physical stations in stops.txt.
var panynjStations = map[sourceapi.Station]struct {
	id           string
	scheduledIDs []string
}{
	sourceapi.Station_NINTH_STREET:        {"place_09S", []string{"781734", "781735"}},
	sourceapi.Station_FOURTEENTH_STREET:   {"place_14S", []string{"781736", "781737"}},
	sourceapi.Station_TWENTY_THIRD_STREET: {"place_23S", []string{"781738", "781739"}},
	sourceapi.Station_THIRTY_THIRD_STREET: {"place_33S", []string{"781740", "781742"}},
	sourceapi.Station_CHRISTOPHER_STREET:  {"place_CHR", []string{"781732", "781733"}},
	sourceapi.Station_EXCHANGE_PLACE:      {"place_EXP", []string{"781730", "781731"}},
	sourceapi.Station_GROVE_STREET:        {"place_GRV", []string{"781726", "781727"}},
	sourceapi.Station_HARRISON:            {"place_HAR", []string{"781720", "781721"}},
	sourceapi.Station_HOBOKEN:             {"place_HOB", []string{"781743", "781744"}},
	sourceapi.Station_JOURNAL_SQUARE:      {"place_JSQ", []string{"781722", "781723", "781724", "781725"}},
	sourceapi.Station_NEWPORT:             {"place_NEW", []string{"781728", "781729"}},
	sourceapi.Station_NEWARK:              {"place_NWK", []string{"781718", "781719"}},
	sourceapi.Station_WORLD_TRADE_CENTER:  {"place_WTC", []string{"781747", "781750"}},
}
