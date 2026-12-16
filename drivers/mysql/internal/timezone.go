package driver

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/logger"
	"github.com/jmoiron/sqlx"
)

const (
	// sessionTimeZoneStateVersion is the first state version whose CDC renders TIMESTAMP columns in the time
	// zone measured from the SQL session. Older state keeps the zone resolved from the server's time zone
	// names, so the TIMESTAMP values an existing job writes do not change on upgrade.
	sessionTimeZoneStateVersion = 10

	// A TIMESTAMP column holds unix seconds from minTimestamp on, zero being its '0000-00-00 00:00:00'. They
	// reach maxTimestamp on MySQL and maxWideTimestamp on MariaDB 11.5 and later, which is also as far as
	// the four bytes the binlog gives a TIMESTAMP go.
	minTimestamp     int64 = 1
	maxTimestamp     int64 = math.MaxInt32
	maxWideTimestamp int64 = math.MaxUint32

	// offsetScanStep is how far apart the scan for offset changes reads the session's UTC offset. A time zone
	// does not move its offset and move it back within a day.
	offsetScanStep int64 = 24 * 60 * 60

	// offsetsPerQuery keeps an offsets query well under the 4096 columns MySQL allows.
	offsetsPerQuery = 500

	// maxOffsetChanges is more offset changes than a time zone has over the TIMESTAMP range, where the busiest
	// IANA zones have a few hundred. A server that reports more is not describing a time zone.
	maxOffsetChanges = 4096

	// maxUTCOffset is further from UTC, in seconds, than a time zone gets.
	maxUTCOffset = 24 * 60 * 60

	sessionTimeZoneName = "MySQL session"
)

// offsetChange is the unix second from which the session renders TIMESTAMP columns at a new UTC offset.
type offsetChange struct {
	at     int64
	offset int // seconds east of UTC
}

// offsetStep is a stretch of unix seconds that begins and ends at different UTC offsets.
type offsetStep struct {
	lo, hi             int64
	loOffset, hiOffset int
}

// sessionTimeZone is the time zone a SQL session renders TIMESTAMP columns in, as measured from the server:
// the UTC offset at minTimestamp, and every later change of it in ascending order.
type sessionTimeZone struct {
	location *time.Location
	initial  int
	changes  []offsetChange
}

func (z *sessionTimeZone) String() string {
	_, offset := time.Now().In(z.location).Zone()
	if len(z.changes) == 0 {
		return "UTC" + formatUTCOffset(offset)
	}
	return fmt.Sprintf("UTC%s now, with %d offset changes over the TIMESTAMP range", formatUTCOffset(offset), len(z.changes))
}

// binlogTimeZone returns the time zone the binlog reader renders TIMESTAMP columns in. The binlog carries a
// TIMESTAMP as unix seconds, while full refresh and incremental read it the way the SQL session renders it,
// so CDC writes the same value only when it renders in the session's zone. DATETIME and DATE carry no zone
// on either path.
func (m *MySQL) binlogTimeZone(ctx context.Context) (*time.Location, error) {
	if constants.LoadedStateVersion < sessionTimeZoneStateVersion {
		m.warnOnTimeZoneMismatch(ctx)
		return m.effectiveTZ, nil
	}

	// A fixed offset in jdbc_url_params.time_zone is the session's zone by definition, so it needs no
	// measurement, and it is the way out where a server cannot be measured.
	override := strings.Trim(strings.TrimSpace(m.config.JDBCURLParams["time_zone"]), `'"`)
	if offset, ok := parseMySQLTimeZoneOffset(override); ok {
		return time.FixedZone(override, offset), nil
	}

	zone, err := measureSessionTimeZone(ctx, m.client)
	if err != nil {
		return nil, fmt.Errorf("failed to measure the time zone of the MySQL session, which CDC needs to write TIMESTAMP columns the way full refresh does; "+
			"setting jdbc_url_params.time_zone to a fixed offset such as '+05:30' skips the measurement: %w", err)
	}
	logger.Infof("CDC renders TIMESTAMP columns in the time zone of the MySQL session: %s", zone)
	return zone.location, nil
}

// warnOnTimeZoneMismatch tells the user when the zone older state renders CDC in is not the session's, which
// is when CDC and full refresh write different values for the same TIMESTAMP. It changes nothing: older state
// keeps its zone so the values it writes stay alike across the upgrade.
func (m *MySQL) warnOnTimeZoneMismatch(ctx context.Context) {
	legacy := m.effectiveTZ
	if constants.LoadedStateVersion < 2 {
		// that far back the binlog reader is given no zone, and renders in the zone of this process
		legacy = time.Local
	}
	if legacy == nil {
		return
	}
	zone, err := measureSessionTimeZone(ctx, m.client)
	if err != nil {
		logger.Debugf("could not compare the CDC time zone with the MySQL session's: %s", err)
		return
	}
	if warning := zone.mismatchWarning(legacy); warning != "" {
		logger.Warn(warning)
	}
}

// mismatchWarning returns the warning for state that renders CDC in the legacy zone while the session is in
// this one, or nothing when the two give every TIMESTAMP the same wall clock.
func (z *sessionTimeZone) mismatchWarning(legacy *time.Location) string {
	at, differs := z.firstDifference(legacy)
	if !differs {
		return ""
	}
	instant := time.Unix(at, 0)
	_, sessionOffset := instant.In(z.location).Zone()
	_, legacyOffset := instant.In(legacy).Zone()
	gap := time.Duration(legacyOffset-sessionOffset) * time.Second
	direction := "ahead of"
	if gap < 0 {
		gap, direction = -gap, "behind"
	}
	// an offset only reaches the binlog reader from state version 3 on, and only a zone that never changes is one
	fix := "the IANA name of the server's time zone in single quotes, such as 'America/New_York', which needs the MySQL time zone tables loaded"
	if len(z.changes) == 0 && z.initial%60 == 0 && constants.LoadedStateVersion > 2 {
		fix = fmt.Sprintf("'%s', with the single quotes", formatUTCOffset(z.initial))
	}
	return fmt.Sprintf("CDC renders TIMESTAMP columns in time zone %s, but the MySQL session that full refresh and incremental read through renders them at %s: "+
		"CDC writes the TIMESTAMP of %s %s %s the value full refresh writes. "+
		"State version %d keeps this, so the values this job writes do not change on upgrade; a new job renders CDC in the session's time zone. "+
		"To make this job's CDC match from the next sync on, set jdbc_url_params.time_zone to %s. Rows CDC has already written stay as they are.",
		legacy, z, instant.UTC().Format(time.RFC3339), gap, direction, constants.LoadedStateVersion, fix)
}

// firstDifference returns a unix second at which other is at a different UTC offset than the zone, preferring
// the current one, and whether there is any over the TIMESTAMP range MySQL has.
func (z *sessionTimeZone) firstDifference(other *time.Location) (int64, bool) {
	differs := func(at int64) bool {
		instant := time.Unix(at, 0)
		_, offset := instant.In(z.location).Zone()
		_, otherOffset := instant.In(other).Zone()
		return offset != otherOffset
	}
	if now := time.Now().Unix(); differs(now) {
		return now, true
	}
	// other may change where the zone does not, so every day is compared, and either side of the zone's own changes
	for at := minTimestamp; at <= maxTimestamp; at += offsetScanStep {
		if differs(at) {
			return at, true
		}
	}
	for _, change := range z.changes {
		for _, at := range []int64{change.at - 1, change.at} {
			if at <= maxTimestamp && differs(at) {
				return at, true
			}
		}
	}
	return 0, false
}

// measureSessionTimeZone returns the time zone the SQL session renders TIMESTAMP columns in, built from the
// UTC offsets the server reports rather than from the zone's name. A name is not enough: the server's system
// zone is an abbreviation such as IST, which three countries share and Go cannot load, and a named zone
// follows the server's own time zone tables, which can differ from the ones this process has.
//
// It reads the offset at the first TIMESTAMP second, finds each day across which the offset changes, and
// halves those days until every change is known to the second.
func measureSessionTimeZone(ctx context.Context, client sqlx.QueryerContext) (*sessionTimeZone, error) {
	offsets, err := sessionUTCOffsets(ctx, client, []int64{minTimestamp})
	if err != nil {
		return nil, err
	}
	if !offsets[0].Valid {
		return nil, unmeasurable("the server did not render unix second %d", minTimestamp)
	}
	zone := &sessionTimeZone{initial: int(offsets[0].Int64)}
	if err := checkUTCOffset(zone.initial); err != nil {
		return nil, err
	}

	// A step one second long is a change; a longer one still has to be narrowed down.
	var steps []offsetStep
	keep := func(step offsetStep) {
		if step.hi-step.lo == 1 {
			zone.changes = append(zone.changes, offsetChange{at: step.hi, offset: step.hiOffset})
			return
		}
		steps = append(steps, step)
	}
	for _, span := range [][2]int64{{minTimestamp, maxTimestamp}, {maxTimestamp, maxWideTimestamp}} {
		found, err := sessionUTCOffsetChanges(ctx, client, span[0], span[1])
		if err != nil {
			return nil, err
		}
		for _, step := range found {
			keep(step)
		}
	}
	for len(steps) > 0 {
		if len(steps)+len(zone.changes) > maxOffsetChanges {
			return nil, unmeasurable("the server reported more than %d UTC offset changes", maxOffsetChanges)
		}
		halved := steps
		steps = nil
		middles := make([]int64, 0, len(halved))
		for _, step := range halved {
			middles = append(middles, step.lo+(step.hi-step.lo)/2)
		}
		offsets, err := sessionUTCOffsets(ctx, client, middles)
		if err != nil {
			return nil, err
		}
		for i, step := range halved {
			if !offsets[i].Valid {
				return nil, unmeasurable("the server did not render unix second %d", middles[i])
			}
			middle := int(offsets[i].Int64)
			if err := checkUTCOffset(middle); err != nil {
				return nil, err
			}
			if middle != step.loOffset {
				keep(offsetStep{lo: step.lo, hi: middles[i], loOffset: step.loOffset, hiOffset: middle})
			}
			if middle != step.hiOffset {
				keep(offsetStep{lo: middles[i], hi: step.hi, loOffset: middle, hiOffset: step.hiOffset})
			}
		}
	}
	slices.SortFunc(zone.changes, func(a, b offsetChange) int { return cmp.Compare(a.at, b.at) })

	zone.location, err = newLocation(sessionTimeZoneName, zone.initial, zone.changes)
	if err != nil {
		return nil, unmeasurable("failed to build a time zone from the measured UTC offsets: %s", err)
	}
	if err := zone.verify(ctx, client); err != nil {
		return nil, err
	}
	return zone, nil
}

// verify reads the session's offset once more around every change and at the ends of the TIMESTAMP range,
// and fails unless the built zone gives the same ones: a zone that disagrees with the session is the very
// mismatch between CDC and full refresh that measuring is there to prevent.
func (z *sessionTimeZone) verify(ctx context.Context, client sqlx.QueryerContext) error {
	instants := []int64{minTimestamp, maxTimestamp, maxWideTimestamp}
	for _, change := range z.changes {
		instants = append(instants, change.at-1, change.at)
	}
	offsets, err := sessionUTCOffsets(ctx, client, instants)
	if err != nil {
		return err
	}
	for i, instant := range instants {
		if !offsets[i].Valid {
			continue // past what the server renders, so past what a TIMESTAMP column of its holds
		}
		if _, offset := time.Unix(instant, 0).In(z.location).Zone(); int64(offset) != offsets[i].Int64 {
			return unmeasurable("the measured time zone is at UTC%s at unix second %d, where the server is at %d seconds from UTC", formatUTCOffset(offset), instant, offsets[i].Int64)
		}
	}
	return nil
}

// sessionUTCOffsets returns the session's UTC offset, in seconds, at each of the given unix seconds. An
// offset is NULL where the server cannot render the instant.
func sessionUTCOffsets(ctx context.Context, client sqlx.QueryerContext, instants []int64) ([]sql.NullInt64, error) {
	offsets := make([]sql.NullInt64, len(instants))
	for start := 0; start < len(instants); start += offsetsPerQuery {
		end := min(start+offsetsPerQuery, len(instants))
		targets := make([]any, 0, end-start)
		for i := start; i < end; i++ {
			targets = append(targets, &offsets[i])
		}
		if err := client.QueryRowxContext(ctx, jdbc.MySQLSessionUTCOffsetsQuery(instants[start:end])).Scan(targets...); err != nil {
			return nil, fmt.Errorf("failed to read the session's UTC offsets: %w", err)
		}
	}
	return offsets, nil
}

// sessionUTCOffsetChanges returns the steps of offsetScanStep seconds from start to end across which the
// session's UTC offset changes, in ascending order.
func sessionUTCOffsetChanges(ctx context.Context, client sqlx.QueryerContext, start, end int64) ([]offsetStep, error) {
	if (end-start)/offsetScanStep >= jdbc.MySQLSessionUTCOffsetStepsLimit {
		return nil, unmeasurable("unix seconds %d to %d are more than %d steps of %d seconds", start, end, jdbc.MySQLSessionUTCOffsetStepsLimit, offsetScanStep)
	}
	rows, err := client.QueryContext(ctx, jdbc.MySQLSessionUTCOffsetChangesQuery(start, end, offsetScanStep))
	if err != nil {
		return nil, fmt.Errorf("failed to scan the session's UTC offset changes: %w", err)
	}
	defer rows.Close()

	var steps []offsetStep
	for rows.Next() {
		var step offsetStep
		if err := rows.Scan(&step.lo, &step.hi, &step.loOffset, &step.hiOffset); err != nil {
			return nil, fmt.Errorf("failed to scan a UTC offset change of the session: %w", err)
		}
		if step.lo < start || step.hi > end || step.lo >= step.hi || step.loOffset == step.hiOffset {
			return nil, unmeasurable("the server reported a UTC offset change from %d to %d seconds between unix seconds %d and %d", step.loOffset, step.hiOffset, step.lo, step.hi)
		}
		if err := cmp.Or(checkUTCOffset(step.loOffset), checkUTCOffset(step.hiOffset)); err != nil {
			return nil, err
		}
		steps = append(steps, step)
		if len(steps) > maxOffsetChanges {
			return nil, unmeasurable("the server reported more than %d UTC offset changes", maxOffsetChanges)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the session's UTC offset changes: %w", err)
	}
	return steps, nil
}

// newLocation returns the time zone that is at the initial UTC offset until the first change, and at each
// change's offset from its second on. Go builds a zone with more than one offset only out of TZif, the format
// of the IANA time zone files (RFC 9636), so the zone is written as one: a version 1 block without
// transitions for readers of 32-bit times, then the version 2 block, whose transition times are 64-bit.
func newLocation(name string, initial int, changes []offsetChange) (*time.Location, error) {
	// One local time type per distinct offset. Go reads the first type for a time before the first
	// transition, so the first one is the initial offset.
	offsets := []int{initial}
	types := make([]byte, 0, len(changes))
	previous := int64(math.MinInt64)
	for _, change := range changes {
		if change.at <= previous {
			return nil, fmt.Errorf("offset changes are not in ascending order at unix second %d", change.at)
		}
		previous = change.at
		index := slices.Index(offsets, change.offset)
		if index < 0 {
			index = len(offsets)
			offsets = append(offsets, change.offset)
		}
		if index > math.MaxUint8 {
			return nil, fmt.Errorf("more than %d distinct UTC offsets", math.MaxUint8+1)
		}
		types = append(types, byte(index))
	}

	// Every type shares one designation: the zone's abbreviations are not known, and nothing here prints one.
	const designation = "MYSQL\x00"
	var data []byte
	header := func(transitions int) {
		data = append(data, "TZif2"...)
		data = append(data, make([]byte, 15)...)
		// no UT/local or standard/wall indicators and no leap seconds, then the transitions, types and designation bytes
		for _, count := range []int{0, 0, 0, transitions, len(offsets), len(designation)} {
			data = binary.BigEndian.AppendUint32(data, uint32(count)) //nolint:gosec // counts are bounded above
		}
	}
	localTimeTypes := func() {
		for _, offset := range offsets {
			data = binary.BigEndian.AppendUint32(data, uint32(int32(offset))) //nolint:gosec // an offset is within maxUTCOffset
			data = append(data, 0, 0)                                         // not daylight saving time, designation at index 0
		}
		data = append(data, designation...)
	}

	header(0)
	localTimeTypes()

	header(len(changes))
	for _, change := range changes {
		data = binary.BigEndian.AppendUint64(data, uint64(change.at)) //nolint:gosec // a transition time is a two's complement int64
	}
	data = append(data, types...)
	localTimeTypes()
	// an empty footer: no rule carries the zone on past its last change
	data = append(data, '\n', '\n')

	return time.LoadLocationFromTZData(name, data)
}

// checkUTCOffset rejects a UTC offset, in seconds, no time zone has.
func checkUTCOffset(offset int) error {
	if offset < -maxUTCOffset || offset > maxUTCOffset {
		return unmeasurable("the server reported a UTC offset of %d seconds", offset)
	}
	return nil
}

// formatUTCOffset writes a UTC offset in seconds the way MySQL takes one: +05:30, with the seconds only
// where there are some.
func formatUTCOffset(offset int) string {
	sign := "+"
	if offset < 0 {
		sign, offset = "-", -offset
	}
	formatted := fmt.Sprintf("%s%02d:%02d", sign, offset/3600, offset%3600/60)
	if seconds := offset % 60; seconds != 0 {
		formatted += fmt.Sprintf(":%02d", seconds)
	}
	return formatted
}

// unmeasurable is the failure of a server whose answers do not describe a time zone. Asking again gets the
// same answers, so it is not retried.
func unmeasurable(format string, args ...any) error {
	return errs.Precondition(errs.CDCPreconditionFailed, codeSessionTimeZoneUnmeasurable,
		fmt.Errorf("%w: %s", constants.ErrNonRetryable, fmt.Sprintf(format, args...)))
}
