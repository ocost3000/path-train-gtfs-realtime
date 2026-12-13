package pathgtfsrt

import (
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"

	gtfs "github.com/jamespfennell/path-train-gtfs-realtime/proto/gtfsrt"
)

var pathLocalTime = func() *time.Location {
	location, err := time.LoadLocation("America/New_York")
	if err != nil {
		panic(err)
	}
	return location
}()

const (
	alertClock = `(\d{1,2}(?::\d{2})?\s*[ap]m)`
	alertRange = alertClock + `\s*(?:-|to|until)\s*` + alertClock
	alertDate  = `((?:mon|tue|wed|thu|fri|sat|sun)(?:day|sday|nesday|rsday|urday)?),?\s+([[:alpha:]]+)\s+(\d{1,2})(?:,\s*(\d{4}))?`
)

var (
	alertNightlyWindow   = regexp.MustCompile(`(?i)\bevery\s+night\s+from\s+(?:about\s+)?` + alertRange + `\b`)
	alertDatedWindow     = regexp.MustCompile(`(?i)\b` + alertClock + `\s+` + alertDate + `\s+(?:-|to|until)\s+` + alertClock + `\s+` + alertDate + `\b`)
	alertWeekendHeader   = regexp.MustCompile(`(?i)^\s*(?:\d{1,2}:\d{2}\s*[ap]m\s*:\s*)?weekend\s+service\s*\(\s*sat\s+(\d{1,2})/(\d{1,2})\s*&\s*sun\s+(\d{1,2})/(\d{1,2})\s*\)\s*:\s*`)
	alertWeekendSeparate = regexp.MustCompile(`(?i)^\s*([^:]+):\s*every\s+\d+\s+minutes?\s*\(\s*sat\s+` + alertRange + `\s*;\s*sun\s+` + alertRange + `\s*\)\s*\.?\s*$`)
	alertWeekendShared   = regexp.MustCompile(`(?i)\bboth\s+days,?\s+` + alertRange + `\s*:\s*`)
	alertWeekendHeadway  = regexp.MustCompile(`(?i)^\s*([^:]+):\s*every\s+\d+\s+minutes?\s*$`)
)

func (a panynjAlert) entities(now time.Time) []*gtfs.FeedEntity {
	subject := alertPunctuation.Replace(a.Subject)
	body := alertPunctuation.Replace(a.Message)
	selectors, effect, resolved := panynjAlertScope(subject, body)
	if resolved {
		return nil
	}

	posted := a.sentAt.In(pathLocalTime)
	if advisories, recognized := a.weekendEntities(now, posted, body); recognized {
		return advisories
	}
	if len(selectors) == 0 {
		return nil
	}
	advisoryText := strings.Join(panynjAlertClauses(body), " ")
	if period := panynjAdvisoryPeriod(posted, subject, advisoryText); period != nil {
		if period.GetEnd() <= uint64(now.Unix()) {
			return nil
		}
		return []*gtfs.FeedEntity{a.entity(a.id, selectors, effect, period)}
	}
	if a.State == "closed" {
		return nil
	}
	// Publication supplies a visibility start for Transiter. The incident's
	// start and end remain unknown when PATH does not give a service window.
	period := &gtfs.TimeRange{Start: ptr(uint64(a.sentAt.Unix()))}
	return []*gtfs.FeedEntity{a.entity(a.id, selectors, effect, period)}
}

func panynjAdvisoryPeriod(posted time.Time, subject, body string) *gtfs.TimeRange {
	if m := alertNightlyWindow.FindStringSubmatch(body); m != nil {
		start, end := alertMinute(m[1]), alertMinute(m[2])
		day := posted
		if start > end && posted.Hour()*60+posted.Minute() < end {
			day = day.AddDate(0, 0, -1)
		}
		return alertSameDayRange(day, start, end)
	}
	if !advisoryScope.MatchString(subject) && !advisoryScope.MatchString(body) {
		return nil
	}
	if m := alertDatedWindow.FindStringSubmatch(body); m != nil {
		startDay := alertNamedDate(posted, m[2:6])
		endDay := alertNamedDate(posted, m[7:11])
		return alertPeriod(alertLocalClock(startDay, alertMinute(m[1])), alertLocalClock(endDay, alertMinute(m[6])))
	}
	return nil
}

func (a panynjAlert) weekendEntities(now, posted time.Time, body string) ([]*gtfs.FeedEntity, bool) {
	header := alertWeekendHeader.FindStringSubmatchIndex(body)
	if header == nil {
		return nil, false
	}
	sat := alertDateNear(posted, alertInt(body[header[2]:header[3]]), alertInt(body[header[4]:header[5]]), time.Saturday, 0)
	sun := alertDateNear(posted, alertInt(body[header[6]:header[7]]), alertInt(body[header[8]:header[9]]), time.Sunday, 0)
	if sat.IsZero() || !sat.AddDate(0, 0, 1).Equal(sun) {
		return nil, false
	}

	windows := make(map[string][]*gtfs.TimeRange)
	recognized := false
	add := func(routes string, periods ...*gtfs.TimeRange) {
		for _, route := range panynjAlertRoutes(routes) {
			for _, period := range periods {
				if period != nil {
					recognized = true
					if period.GetEnd() > uint64(now.Unix()) {
						windows[route] = append(windows[route], period)
					}
				}
			}
		}
	}

	details := body[header[1]:]
	shared := alertWeekendShared.FindStringSubmatchIndex(details)
	separate := details
	if shared != nil {
		start := alertMinute(details[shared[2]:shared[3]])
		end := alertMinute(details[shared[4]:shared[5]])
		satWindow, sunWindow := alertSameDayRange(sat, start, end), alertSameDayRange(sun, start, end)
		for _, clause := range panynjAlertClauses(details[shared[1]:]) {
			if m := alertWeekendHeadway.FindStringSubmatch(clause); m != nil {
				add(m[1], satWindow, sunWindow)
			}
		}
		separate = details[:shared[0]]
	}
	if m := alertWeekendSeparate.FindStringSubmatch(separate); m != nil && !alternateTravel.MatchString(m[1]) {
		add(m[1], alertSameDayRange(sat, alertMinute(m[2]), alertMinute(m[3])),
			alertSameDayRange(sun, alertMinute(m[4]), alertMinute(m[5])))
	}

	var entities []*gtfs.FeedEntity
	for route, periods := range windows {
		sort.Slice(periods, func(i, j int) bool {
			if periods[i].GetStart() == periods[j].GetStart() {
				return periods[i].GetEnd() < periods[j].GetEnd()
			}
			return periods[i].GetStart() < periods[j].GetStart()
		})
		unique := periods[:1]
		for _, p := range periods[1:] {
			last := unique[len(unique)-1]
			if p.GetStart() != last.GetStart() || p.GetEnd() != last.GetEnd() {
				unique = append(unique, p)
			}
		}
		selectors := []*gtfs.EntitySelector{{RouteId: ptr(route)}}
		entities = append(entities, a.entity(a.id+"-"+route, selectors, gtfs.Alert_MODIFIED_SERVICE.Enum(), unique...))
	}
	return entities, recognized
}

func alertNamedDate(posted time.Time, parts []string) time.Time {
	weekday, month := -1, 0
	for day := time.Sunday; day <= time.Saturday; day++ {
		if strings.EqualFold(parts[0], day.String()) || strings.EqualFold(parts[0], day.String()[:3]) {
			weekday = int(day)
			break
		}
	}
	for m := time.January; m <= time.December; m++ {
		if strings.EqualFold(parts[1], m.String()) || strings.EqualFold(parts[1], m.String()[:3]) {
			month = int(m)
			break
		}
	}
	return alertDateNear(posted, month, alertInt(parts[2]), time.Weekday(weekday), alertInt(parts[3]))
}

func alertDateNear(posted time.Time, month, day int, weekday time.Weekday, year int) time.Time {
	if year != 0 {
		date := time.Date(year, time.Month(month), day, 0, 0, 0, 0, pathLocalTime)
		if date.Month() == time.Month(month) && date.Day() == day && date.Weekday() == weekday {
			return date
		}
		return time.Time{}
	}
	posted = time.Date(posted.Year(), posted.Month(), posted.Day(), 12, 0, 0, 0, pathLocalTime)
	for offset := -14; offset <= 14; offset++ {
		date := posted.AddDate(0, 0, offset)
		if date.Month() == time.Month(month) && date.Day() == day && date.Weekday() == weekday {
			return time.Date(date.Year(), date.Month(), date.Day(), 0, 0, 0, 0, pathLocalTime)
		}
	}
	return time.Time{}
}

func alertInt(value string) int {
	n, _ := strconv.Atoi(value)
	return n
}

func alertMinute(value string) int {
	value = strings.ReplaceAll(strings.ToLower(value), " ", "")
	for _, layout := range []string{"3:04pm", "3pm"} {
		if parsed, err := time.Parse(layout, value); err == nil {
			return parsed.Hour()*60 + parsed.Minute()
		}
	}
	return -1
}

func alertSameDayRange(day time.Time, start, end int) *gtfs.TimeRange {
	if day.IsZero() || start == end {
		return nil
	}
	endDay := day
	if start > end {
		endDay = day.AddDate(0, 0, 1)
	}
	return alertPeriod(alertLocalClock(day, start), alertLocalClock(endDay, end))
}

func alertLocalClock(day time.Time, minute int) time.Time {
	if day.IsZero() || minute < 0 {
		return time.Time{}
	}
	local := time.Date(day.Year(), day.Month(), day.Day(), minute/60, minute%60, 0, 0, pathLocalTime)
	if local.Hour()*60+local.Minute() != minute {
		return time.Time{} // This wall time does not exist on the spring transition.
	}
	for _, delta := range []time.Duration{-time.Hour, time.Hour} {
		other := local.Add(delta)
		if other.Hour()*60+other.Minute() == minute {
			return time.Time{} // The source did not disambiguate the repeated fall hour.
		}
	}
	return local
}

func alertPeriod(start, end time.Time) *gtfs.TimeRange {
	if start.IsZero() || end.IsZero() || !end.After(start) || start.Unix() < 0 {
		return nil
	}
	return &gtfs.TimeRange{Start: ptr(uint64(start.Unix())), End: ptr(uint64(end.Unix()))}
}
