package pathgtfsrt

import (
	"regexp"
	"sort"
	"strings"

	gtfs "github.com/jamespfennell/path-train-gtfs-realtime/proto/gtfsrt"
	sourceapi "github.com/jamespfennell/path-train-gtfs-realtime/proto/sourceapi"
)

const panynjAgencyID = "151"

var (
	alertPunctuation = strings.NewReplacer("–", "-", "—", "-", "‑", "-", "−", "-", "\u00a0", " ", "’", "'")

	alertClauseSplit = regexp.MustCompile(`(?i)[.!?](?:\s+|$)|[;\n]+|\s+\b(?:but|while|however)\b\s+`)
	alternateTravel  = regexp.MustCompile(`(?i)\b(?:cross[- ]?honor(?:s|ed|ing)?|honor(?:s|ed|ing)?\s+path(?:\s+(?:tickets?|fares?|riders?))?|(?:alternate|alternative)\s+(?:travel|service|routes?|options?)|as\s+an\s+alternative|(?:please\s+)?(?:use|take|consider)|travel\s+via|instead)\b`)
	alternateHeading = regexp.MustCompile(`(?i)^\s*(?:alternate|alternative)\s+(?:travel|service|routes?|options?)\s*:`)
	travelDirective  = regexp.MustCompile(`(?i)\b(?:use|take|consider|travel\s+via)\b`)
	clauseJoin       = regexp.MustCompile(`(?i),|\s+\band\b\s+`)
	resumedService   = regexp.MustCompile(`(?i)\b(?:resum(?:ing|ed)\s+normal\s+service|normal\s+service\s+(?:(?:has\s+been|has|is)\s+)?(?:resumed|restored)|(?:is|has\s+been)\s+resolved|once\s+again\s+departing\s+from\s+their\s+normal)\b`)
	futureCondition  = regexp.MustCompile(`(?i)\b(?:until|once|when|if)\b`)
	activeDisruption = regexp.MustCompile(`(?i)\b(?:delayed|(?:residual|with)\s+(?:(?:significant|major|severe|heavy|residual)\s+)?delays|suspended|no\s+service|(?:is|are|remains?)\s+closed|temporarily)\b`)
	normalService    = regexp.MustCompile(`(?i)\b(?:(?:runs?|running|operat(?:e|es|ing))\s+(?:normally|with\s+normal\s+service)|no\s+(?:service\s+)?(?:delays?|disruptions?|changes?))\b`)
	serviceImpact    = regexp.MustCompile(`(?i)\b(?:delay(?:s|ed)?|suspend(?:ed|s)?|no\s+service|clos(?:e|es|ed|ure|ures)|disrupt(?:ions?|ed)|interruptions?|bypass(?:es|ing)?|temporarily|out\s+of\s+service|operat(?:e|es|ing)\s+from|every\s+\d+\s+minutes?)\b`)
	systemwide       = regexp.MustCompile(`(?i)\b(?:system[- ]?wide\s+(?:delays?|closures?|service\s+(?:changes?|suspensions?|disruptions?|interruptions?))|all\s+(?:path\s+)?(?:lines|routes)\b|all\s+path\s+(?:trains|service)\s+(?:(?:is|are|has\s+been)\s+)?(?:suspended|delayed|disrupted)|(?:delays?|delayed|suspended|no\s+service|service\s+(?:changes?|suspension|disruptions?))\s+(?:system[- ]?wide|throughout\s+the\s+path\s+system))\b`)

	noService     = regexp.MustCompile(`(?i)\b(?:no\s+(?:(?:path|train)\s+)?service|(?:fully\s+)?suspended|stations?\s+(?:will\s+)?clos(?:e|es|ed)|stations?\s+(?:is|are)\s+closed)\b`)
	partialScope  = regexp.MustCompile(`(?i)\b(?:partially|some\s+trains|between|single[- ]track(?:ing)?|elevators?|escalators?|delays?|delayed)\b`)
	explicitDelay = regexp.MustCompile(`(?i)\b(?:significant|major|severe|heavy)\s+delays?\b`)
	stationImpact = regexp.MustCompile(`(?i)\b(?:stations?|platforms?|(?:bound\s+)?tracks?|elevators?|escalators?|at|from)\b`)
	advisoryScope = regexp.MustCompile(`(?i)\b(?:advisory|scheduled|planned|weekend\s+service)\b`)
)

var alertRouteNames = regexp.MustCompile(`(?i)\b(?:(?P<red>(?:newark(?:\s+penn(?:\s+station)?)?|nwk)\s*(?:[-/]|\s+to\s+)\s*(?:world\s+trade\s+center|wtc))|(?P<gre>(?:hoboken|hob)\s*(?:[-/]|\s+to\s+)\s*(?:world\s+trade\s+center|wtc))|(?P<blu>(?:hoboken|hob)\s*(?:[-/]|\s+to\s+)\s*33(?:rd)?(?:\s+st(?:reet)?\.?)?)|(?P<jsq>(?:journal\s+square|jsq)\s*(?:[-/]|\s+to\s+)\s*33(?:rd)?(?:\s+st(?:reet)?\.?)?)(?P<via>\s*\(?via\s+(?:hoboken|hob)\b\)?)?)\b`)

var alertStationNames = regexp.MustCompile(`(?i)\b(?:newark(?:\s+penn(?:\s+station)?)?|nwk|harrison|har|journal\s+square|jsq|grove\s+(?:st|street)|grv|exchange\s+place|exp|newport|hoboken|hob|world\s+trade\s+center|wtc|christopher\s+(?:st|street)|chr|(?:0?9(?:th)?|14(?:th)?|23(?:rd)?|33(?:rd)?)\s+(?:st|street))\b`)
var alertDirectionSuffix = regexp.MustCompile(`(?i)^\s*-?\s*bound\b`)

var alertStationAliases = map[string]sourceapi.Station{
	"newark": sourceapi.Station_NEWARK, "newark penn": sourceapi.Station_NEWARK, "newark penn station": sourceapi.Station_NEWARK, "nwk": sourceapi.Station_NEWARK,
	"harrison": sourceapi.Station_HARRISON, "har": sourceapi.Station_HARRISON,
	"journal square": sourceapi.Station_JOURNAL_SQUARE, "jsq": sourceapi.Station_JOURNAL_SQUARE,
	"grove st": sourceapi.Station_GROVE_STREET, "grv": sourceapi.Station_GROVE_STREET,
	"exchange place": sourceapi.Station_EXCHANGE_PLACE, "exp": sourceapi.Station_EXCHANGE_PLACE,
	"newport": sourceapi.Station_NEWPORT,
	"hoboken": sourceapi.Station_HOBOKEN, "hob": sourceapi.Station_HOBOKEN,
	"world trade center": sourceapi.Station_WORLD_TRADE_CENTER, "wtc": sourceapi.Station_WORLD_TRADE_CENTER,
	"christopher st": sourceapi.Station_CHRISTOPHER_STREET, "chr": sourceapi.Station_CHRISTOPHER_STREET,
	"9 st": sourceapi.Station_NINTH_STREET, "09 st": sourceapi.Station_NINTH_STREET, "9th st": sourceapi.Station_NINTH_STREET, "09th st": sourceapi.Station_NINTH_STREET,
	"14 st": sourceapi.Station_FOURTEENTH_STREET, "14th st": sourceapi.Station_FOURTEENTH_STREET,
	"23 st": sourceapi.Station_TWENTY_THIRD_STREET, "23rd st": sourceapi.Station_TWENTY_THIRD_STREET,
	"33 st": sourceapi.Station_THIRTY_THIRD_STREET, "33rd st": sourceapi.Station_THIRTY_THIRD_STREET,
}

func panynjAlertRoutes(text string) []string {
	var routes []string
	for _, match := range alertRouteNames.FindAllStringSubmatch(text, -1) {
		var route sourceapi.Route
		switch {
		case match[1] != "":
			route = sourceapi.Route_NWK_WTC
		case match[2] != "":
			route = sourceapi.Route_HOB_WTC
		case match[3] != "":
			route = sourceapi.Route_HOB_33
		case match[5] != "":
			route = sourceapi.Route_JSQ_33_HOB
		default:
			route = sourceapi.Route_JSQ_33
		}
		routes = append(routes, panynjRouteIDs[route])
	}
	return routes
}

func panynjAlertStops(text string) []string {
	var stops []string
	for _, match := range alertStationNames.FindAllStringIndex(text, -1) {
		if alertDirectionSuffix.MatchString(text[match[1]:]) {
			continue
		}
		name := strings.Join(strings.Fields(strings.ToLower(text[match[0]:match[1]])), " ")
		if strings.HasSuffix(name, " street") {
			name = strings.TrimSuffix(name, " street") + " st"
		}
		if station, ok := alertStationAliases[name]; ok {
			stops = append(stops, panynjStations[station].id)
		}
	}
	return stops
}

func panynjAlertClauses(text string) []string {
	var affected []string
	for _, clause := range alertClauseSplit.Split(text, -1) {
		if alternateHeading.MatchString(clause) {
			break
		}
		marker := alternateTravel.FindStringIndex(clause)
		if marker != nil {
			if travelDirective.MatchString(clause[marker[0]:marker[1]]) {
				clause = clause[:marker[0]]
				if !serviceImpact.MatchString(clause) {
					continue
				}
			} else {
				clause = beforeUnaffectedService(clause[:marker[0]])
			}
		}
		if marker := normalService.FindStringIndex(clause); marker != nil {
			clause = beforeUnaffectedService(clause[:marker[0]])
		}
		if strings.TrimSpace(clause) != "" {
			affected = append(affected, clause)
		}
	}
	return affected
}

func beforeUnaffectedService(prefix string) string {
	impact := serviceImpact.FindStringIndex(prefix)
	if impact == nil {
		return ""
	}
	// Keep the preceding disruption when a second route is the subject of
	// an alternate or normal-service clause.
	tail := prefix[impact[1]:]
	if len(panynjAlertRoutes(tail)) == 0 && len(panynjAlertStops(tail)) == 0 {
		return prefix
	}
	joins := clauseJoin.FindAllStringIndex(tail, -1)
	if len(joins) > 0 {
		return prefix[:impact[1]+joins[0][0]]
	}
	return prefix[:impact[1]]
}

func panynjAlertRestored(clause string) bool {
	match := resumedService.FindStringIndex(clause)
	return match != nil && !futureCondition.MatchString(clause[:match[0]])
}

func panynjAlertScope(subject, body string) ([]*gtfs.EntitySelector, *gtfs.Alert_Effect, bool) {
	subjectClauses := panynjAlertClauses(subject)
	bodyClauses := panynjAlertClauses(body)
	routes := make(map[string]bool)
	stops := make(map[string]bool)
	bodyRoutes := make(map[string]bool)
	for _, clause := range bodyClauses {
		if panynjAlertRestored(clause) && !activeDisruption.MatchString(clause) {
			continue
		}
		for _, route := range panynjAlertRoutes(clause) {
			bodyRoutes[route] = true
			routes[route] = true
		}
	}
	// Only use the subject's route when the body does not identify the service.
	// A route present only in the body's alternate or restoration text is excluded.
	if len(bodyRoutes) == 0 {
		bodyMentions := make(map[string]bool)
		for _, route := range panynjAlertRoutes(body) {
			bodyMentions[route] = true
		}
		for _, clause := range subjectClauses {
			for _, route := range panynjAlertRoutes(clause) {
				if !bodyMentions[route] {
					routes[route] = true
				}
			}
		}
	}

	var effect *gtfs.Alert_Effect
	var effectSet, mixed, resolved, ongoing, agency bool
	for _, clause := range bodyClauses {
		restored := panynjAlertRestored(clause)
		resolved = resolved || restored
		ongoing = ongoing || (activeDisruption.MatchString(clause) && !restored)
	}
	for _, clause := range append(bodyClauses, subjectClauses...) {
		restored := panynjAlertRestored(clause)
		impact := serviceImpact.MatchString(clause)
		resolved = resolved || restored
		if restored {
			continue
		}
		isSystemwide := systemwide.MatchString(clause)
		agency = agency || isSystemwide
		stopIDs := panynjAlertStops(clause)
		if stationImpact.MatchString(clause) && (impact || advisoryScope.MatchString(clause) || stationNotice.MatchString(clause)) {
			for _, stop := range stopIDs {
				stops[stop] = true
			}
		}
		if !impact || (!isSystemwide && len(panynjAlertRoutes(clause)) == 0 && len(stopIDs) == 0 && len(routes)+len(stops) == 0) {
			continue
		}
		current := panynjAlertEffect(clause)
		if effectSet && (current == nil || effect == nil || *effect != *current) {
			mixed = true
		}
		effect, effectSet = current, true
	}
	if mixed {
		effect = nil
	}

	var selectors []*gtfs.EntitySelector
	switch {
	case agency:
		selectors = append(selectors, &gtfs.EntitySelector{AgencyId: ptr(panynjAgencyID)})
	case len(routes) > 0:
		for _, id := range sortedAlertIDs(routes) {
			selectors = append(selectors, &gtfs.EntitySelector{RouteId: ptr(id)})
		}
	default:
		for _, id := range sortedAlertIDs(stops) {
			selectors = append(selectors, &gtfs.EntitySelector{StopId: ptr(id)})
		}
	}
	return selectors, effect, resolved && !ongoing
}

var stationNotice = regexp.MustCompile(`(?i)\b(?:elevators?|escalators?|maintenance|construction|power\s+outage|platforms?)\b`)

func panynjAlertEffect(clause string) *gtfs.Alert_Effect {
	if noService.MatchString(clause) {
		if !partialScope.MatchString(clause) {
			return gtfs.Alert_NO_SERVICE.Enum()
		}
		return nil
	}
	if explicitDelay.MatchString(clause) {
		return gtfs.Alert_SIGNIFICANT_DELAYS.Enum()
	}
	return nil
}

func sortedAlertIDs(ids map[string]bool) []string {
	keys := make([]string, 0, len(ids))
	for id := range ids {
		keys = append(keys, id)
	}
	sort.Strings(keys)
	return keys
}
