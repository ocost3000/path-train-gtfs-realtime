package pathgtfsrt

import (
	"strings"

	sourceapi "github.com/jamespfennell/path-train-gtfs-realtime/proto/sourceapi"
)

const (
	ViaHobokenSuffix = "via hoboken"
)

func applyRouteQaToTrain(train *sourceapi.GetUpcomingTrainsResponse_UpcomingTrain) {
	if train.Route != sourceapi.Route_JSQ_33_HOB && train.Route != sourceapi.Route_JSQ_33 {
		return
	}
	headsign := strings.TrimSpace(train.Headsign)
	if headsign == "" {
		headsign = strings.TrimSpace(train.LineName)
	}
	if isViaHoboken(headsign) {
		train.Route = sourceapi.Route_JSQ_33_HOB
	} else if headsign != "" {
		train.Route = sourceapi.Route_JSQ_33
	}
}

func isViaHoboken(headsign string) bool {
	headsign = strings.ToLower(strings.TrimSpace(headsign))
	return strings.HasSuffix(headsign, ViaHobokenSuffix) || strings.HasSuffix(headsign, "(via hoboken)")
}
