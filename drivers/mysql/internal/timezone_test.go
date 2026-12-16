package driver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"sync"
	"testing"
	"time"
	_ "time/tzdata" // the zones under test, whatever the host has installed

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/testutils"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// zoneServer answers the session UTC offset queries the way a MySQL server whose session is in location does,
// so the measurement meets every offset change of real time zones without a server for each.
type zoneServer struct {
	location *time.Location
	// last is the last unix second the server renders; past it an offset is NULL
	last int64
	// answer replaces the offset the server reports at a unix second, when set
	answer func(at int64) driver.Value
	// fail is the error every query returns, when set
	fail    error
	queries int
}

var (
	stepsPattern   = regexp.MustCompile(`series\.n \* (\d+) \+ (\d+) < (\d+)`)
	instantPattern = regexp.MustCompile(`FROM_UNIXTIME\((\d+)\)`)
)

func (s *zoneServer) offset(at int64) driver.Value {
	if s.answer != nil {
		return s.answer(at)
	}
	if at < minTimestamp || at > s.last {
		return nil
	}
	_, offset := time.Unix(at, 0).In(s.location).Zone()
	return int64(offset)
}

func (s *zoneServer) query(query string) (driver.Rows, error) {
	s.queries++
	if s.fail != nil {
		return nil, s.fail
	}
	number := func(text string) int64 {
		value, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			panic(err)
		}
		return value
	}
	if match := stepsPattern.FindStringSubmatch(query); match != nil {
		step, start, end := number(match[1]), number(match[2]), number(match[3])
		rows := &zoneRows{columns: []string{"lo", "hi", "lo_offset", "hi_offset"}}
		for lo := start; lo < end; lo += step {
			hi := min(lo+step, end)
			loOffset, hiOffset := s.offset(lo), s.offset(hi)
			if loOffset == nil || hiOffset == nil || loOffset == hiOffset {
				continue
			}
			rows.values = append(rows.values, []driver.Value{lo, hi, loOffset, hiOffset})
		}
		return rows, nil
	}
	rows := &zoneRows{values: [][]driver.Value{nil}}
	for i, match := range instantPattern.FindAllStringSubmatch(query, -1) {
		rows.columns = append(rows.columns, fmt.Sprintf("offset_%d", i))
		rows.values[0] = append(rows.values[0], s.offset(number(match[1])))
	}
	return rows, nil
}

func (s *zoneServer) Connect(context.Context) (driver.Conn, error) { return zoneConn{s}, nil }
func (s *zoneServer) Driver() driver.Driver                        { return zoneDriver{} }

type zoneDriver struct{}

func (zoneDriver) Open(string) (driver.Conn, error) { return nil, errors.New("not supported") }

type zoneConn struct{ server *zoneServer }

func (zoneConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (zoneConn) Begin() (driver.Tx, error)           { return nil, errors.New("not supported") }
func (zoneConn) Close() error                        { return nil }
func (c zoneConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	return c.server.query(query)
}

type zoneRows struct {
	columns []string
	values  [][]driver.Value
}

func (r *zoneRows) Columns() []string { return r.columns }
func (r *zoneRows) Close() error      { return nil }
func (r *zoneRows) Next(dest []driver.Value) error {
	if len(r.values) == 0 {
		return io.EOF
	}
	copy(dest, r.values[0])
	r.values = r.values[1:]
	return nil
}

func (s *zoneServer) client(t *testing.T) *sqlx.DB {
	t.Helper()
	db := sqlx.NewDb(sql.OpenDB(s), "mysql")
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func loadLocation(t *testing.T, name string) *time.Location {
	t.Helper()
	location, err := time.LoadLocation(name)
	require.NoError(t, err)
	return location
}

func offsetIn(location *time.Location, at int64) int {
	_, offset := time.Unix(at, 0).In(location).Zone()
	return offset
}

// expectSessionTimeZone answers the queries that measure the session's time zone as a server in UTC does.
func expectSessionTimeZone(mock sqlmock.Sqlmock) {
	mock.ExpectQuery(jdbc.MySQLSessionUTCOffsetsQuery([]int64{minTimestamp})).WillReturnRows(sqlmock.NewRows([]string{"first"}).AddRow(0))
	for _, span := range [][2]int64{{minTimestamp, maxTimestamp}, {maxTimestamp, maxWideTimestamp}} {
		mock.ExpectQuery(jdbc.MySQLSessionUTCOffsetChangesQuery(span[0], span[1], offsetScanStep)).
			WillReturnRows(sqlmock.NewRows([]string{"lo", "hi", "lo_offset", "hi_offset"}))
	}
	mock.ExpectQuery(jdbc.MySQLSessionUTCOffsetsQuery([]int64{minTimestamp, maxTimestamp, maxWideTimestamp})).
		WillReturnRows(sqlmock.NewRows([]string{"first", "last", "wide"}).AddRow(0, 0, nil))
}

func TestMeasureSessionTimeZone(t *testing.T) {
	servers := []struct {
		name string
		last int64
	}{
		{"MySQL before 8.0.28 renders to 2038", maxTimestamp},
		{"MariaDB 11.5 renders to 2106", maxWideTimestamp},
		{"MySQL 8.0.28 renders to 3001", 32536771199},
	}
	zones := []struct {
		name string
		// fixed zones have no offset change over the TIMESTAMP range
		fixed bool
	}{
		{name: "UTC", fixed: true},
		{name: "Asia/Kolkata", fixed: true}, // IST, the system zone Go cannot load
		{name: "Asia/Tokyo", fixed: true},
		{name: "America/New_York"},
		{name: "Europe/London"},
		{name: "Europe/Dublin"}, // the other IST, whose daylight saving runs backwards in winter
		{name: "Asia/Jerusalem"},
		{name: "Australia/Sydney"},
		{name: "Australia/Lord_Howe"}, // daylight saving of half an hour
		{name: "America/Sao_Paulo"},   // daylight saving until 2019
		{name: "Asia/Shanghai"},       // daylight saving from 1986 to 1991
		{name: "Asia/Singapore"},      // +07:30 until 1982
		{name: "Asia/Kathmandu"},      // +05:30 until 1986
		{name: "Africa/Casablanca"},   // an offset change either side of every Ramadan
		{name: "Pacific/Apia"},        // crossed the date line in 2011
		{name: "Asia/Pyongyang"},      // half an hour back in 2015, and forward again in 2018
	}
	for _, server := range servers {
		for _, zone := range zones {
			t.Run(server.name+"/"+zone.name, func(t *testing.T) {
				t.Parallel()
				location := loadLocation(t, zone.name)
				measured, err := measureSessionTimeZone(t.Context(), (&zoneServer{location: location, last: server.last}).client(t))
				require.NoError(t, err)
				require.Equal(t, zone.fixed, len(measured.changes) == 0, "offset changes: %d", len(measured.changes))
				require.Equal(t, offsetIn(location, minTimestamp), measured.initial)

				// every change measured is one the zone has, to the second
				previous := measured.initial
				for _, change := range measured.changes {
					require.NotEqual(t, previous, change.offset, "no change at %d", change.at)
					require.Equal(t, previous, offsetIn(location, change.at-1), "second before the change at %d", change.at)
					require.Equal(t, change.offset, offsetIn(location, change.at), "change at %d", change.at)
					previous = change.offset
				}
				// and none is missing: a missed change leaves the offset wrong until the next one
				limit := min(server.last, maxWideTimestamp)
				for at := minTimestamp; at <= limit; at += 13*60*60 + 311 {
					if want, got := offsetIn(location, at), offsetIn(measured.location, at); want != got {
						t.Fatalf("at unix second %d the zone is at %d seconds from UTC, measured %d", at, want, got)
					}
				}
			})
		}
	}
}

// The binlog reader formats a TIMESTAMP in the zone it is given, so the measured zone has to give the wall
// clock the SQL session shows. The values are the ones a fixed offset taken when the sync starts gets wrong.
func TestMeasureSessionTimeZone_RendersTheSessionWallClock(t *testing.T) {
	testCases := []struct {
		zone, instant, want string
	}{
		{"Asia/Kolkata", "2026-07-09T04:53:15Z", "2026-07-09 10:23:15"},
		// daylight saving: the offset depends on the value, not on when the sync starts
		{"America/New_York", "2026-07-09T14:23:15Z", "2026-07-09 10:23:15"},
		{"America/New_York", "2026-01-09T15:23:15Z", "2026-01-09 10:23:15"},
		{"Europe/London", "2026-07-01T11:00:00Z", "2026-07-01 12:00:00"},
		{"Europe/London", "2026-01-01T12:00:00Z", "2026-01-01 12:00:00"},
		{"Australia/Sydney", "2026-01-01T01:00:00Z", "2026-01-01 12:00:00"},
		{"Australia/Sydney", "2026-07-01T02:00:00Z", "2026-07-01 12:00:00"},
		// the offset changed in the past, with no daylight saving today
		{"Asia/Singapore", "1975-06-01T04:30:00Z", "1975-06-01 12:00:00"},
		{"Asia/Singapore", "2026-06-01T04:00:00Z", "2026-06-01 12:00:00"},
		{"Asia/Kathmandu", "1985-06-01T06:30:00Z", "1985-06-01 12:00:00"},
		{"Asia/Kathmandu", "2026-06-01T06:15:00Z", "2026-06-01 12:00:00"},
		{"Asia/Shanghai", "1988-07-01T03:00:00Z", "1988-07-01 12:00:00"},
		{"Asia/Shanghai", "2026-07-01T04:00:00Z", "2026-07-01 12:00:00"},
		{"America/Sao_Paulo", "2018-12-10T12:00:00Z", "2018-12-10 10:00:00"},
		{"America/Sao_Paulo", "2026-12-10T13:00:00Z", "2026-12-10 10:00:00"},
	}
	measured := map[string]*sessionTimeZone{}
	for _, tc := range testCases {
		t.Run(tc.zone+" "+tc.instant, func(t *testing.T) {
			zone, ok := measured[tc.zone]
			if !ok {
				var err error
				zone, err = measureSessionTimeZone(t.Context(), (&zoneServer{location: loadLocation(t, tc.zone), last: maxTimestamp}).client(t))
				require.NoError(t, err)
				measured[tc.zone] = zone
			}
			instant, err := time.Parse(time.RFC3339, tc.instant)
			require.NoError(t, err)
			require.Equal(t, tc.want, instant.In(zone.location).Format(time.DateTime))
		})
	}
}

func TestMeasureSessionTimeZone_Unmeasurable(t *testing.T) {
	flips := 0
	testCases := []struct {
		name    string
		server  *zoneServer
		wantErr string
		// unclassified errors are the server's own, which the driver's classifier reads
		unclassified bool
	}{
		{
			name:    "a server that renders no instant",
			server:  &zoneServer{answer: func(int64) driver.Value { return nil }},
			wantErr: "the server did not render unix second 1",
		},
		{
			name:    "an offset no time zone has",
			server:  &zoneServer{answer: func(int64) driver.Value { return int64(200000) }},
			wantErr: "the server reported a UTC offset of 200000 seconds",
		},
		{
			name: "an offset that changes every day is not a time zone",
			server: &zoneServer{answer: func(at int64) driver.Value {
				return (at / offsetScanStep) % 7 * 60
			}},
			wantErr: "the server reported more than 4096 UTC offset changes",
		},
		{
			// the time zone changed under the measurement: what was built no longer renders what the session does
			name: "a session that no longer agrees with what was measured",
			server: &zoneServer{answer: func(int64) driver.Value {
				flips++
				if flips == 1 {
					return int64(-18000)
				}
				return int64(19800)
			}},
			wantErr: "the measured time zone is at UTC-05:00 at unix second 1, where the server is at 19800 seconds from UTC",
		},
		{
			name:         "a query the server refuses",
			server:       &zoneServer{fail: errors.New("connection reset")},
			wantErr:      "failed to read the session's UTC offsets: connection reset",
			unclassified: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			zone, err := measureSessionTimeZone(t.Context(), tc.server.client(t))
			require.ErrorContains(t, err, tc.wantErr)
			require.Nil(t, zone)
			// answers that describe no time zone stay the same on a retry; a query that failed may not
			require.Equal(t, !tc.unclassified, errors.Is(err, constants.ErrNonRetryable))
			if !tc.unclassified {
				require.Equal(t, codeSessionTimeZoneUnmeasurable, errs.From(err).Code)
				require.Equal(t, errs.CDCPreconditionFailed, errs.From(err).Category)
			}
		})
	}
}

func TestNewLocation(t *testing.T) {
	t.Run("without changes the zone is at one offset throughout", func(t *testing.T) {
		location, err := newLocation("fixed", 19800, nil)
		require.NoError(t, err)
		require.Equal(t, "fixed", location.String())
		for _, at := range []int64{-5_000_000_000, 0, minTimestamp, maxTimestamp, maxWideTimestamp, 9_000_000_000} {
			require.Equal(t, 19800, offsetIn(location, at), "unix second %d", at)
		}
	})

	t.Run("each change holds from its second until the next", func(t *testing.T) {
		location, err := newLocation("changing", 3600, []offsetChange{
			{at: 1000, offset: 7200},
			{at: 2000, offset: 3600},
			{at: 5_000_000_000, offset: -1800}, // past 32-bit unix seconds
		})
		require.NoError(t, err)
		for at, want := range map[int64]int{
			-5_000_000_000: 3600, // before the first change it is the initial offset, however far back
			999:            3600,
			1000:           7200,
			1999:           7200,
			2000:           3600,
			4_999_999_999:  3600,
			5_000_000_000:  -1800,
			9_000_000_000:  -1800, // no rule carries the zone on, so the last offset stays
		} {
			require.Equal(t, want, offsetIn(location, at), "unix second %d", at)
		}
	})

	t.Run("changes out of order are rejected", func(t *testing.T) {
		_, err := newLocation("unordered", 0, []offsetChange{{at: 2000, offset: 3600}, {at: 1000, offset: 0}})
		require.ErrorContains(t, err, "not in ascending order at unix second 1000")
		_, err = newLocation("repeated", 0, []offsetChange{{at: 1000, offset: 3600}, {at: 1000, offset: 0}})
		require.ErrorContains(t, err, "not in ascending order at unix second 1000")
	})

	t.Run("a zone has room for 256 distinct offsets", func(t *testing.T) {
		changes := make([]offsetChange, 0, 256)
		for i := 1; i <= 255; i++ {
			changes = append(changes, offsetChange{at: int64(i) * 1000, offset: i})
		}
		location, err := newLocation("full", 0, changes)
		require.NoError(t, err)
		require.Equal(t, 255, offsetIn(location, 255_000))

		_, err = newLocation("overfull", 0, append(changes, offsetChange{at: 256_000, offset: 256}))
		require.ErrorContains(t, err, "more than 256 distinct UTC offsets")
	})
}

func TestFormatUTCOffset(t *testing.T) {
	for offset, want := range map[int]string{
		0:      "+00:00",
		19800:  "+05:30",
		-18000: "-05:00",
		-1800:  "-00:30",
		50400:  "+14:00",
		21208:  "+05:53:28", // Kolkata's local mean time, the one offset here with seconds
	} {
		require.Equal(t, want, formatUTCOffset(offset))
	}
}

func TestSessionTimeZone_FirstDifference(t *testing.T) {
	measure := func(t *testing.T, name string) *sessionTimeZone {
		zone, err := measureSessionTimeZone(t.Context(), (&zoneServer{location: loadLocation(t, name), last: maxTimestamp}).client(t))
		require.NoError(t, err)
		return zone
	}

	t.Run("a zone at the same offsets does not differ", func(t *testing.T) {
		_, differs := measure(t, "Asia/Kolkata").firstDifference(time.FixedZone("+05:30", 19800))
		require.False(t, differs)
		_, differs = measure(t, "America/New_York").firstDifference(loadLocation(t, "America/New_York"))
		require.False(t, differs)
	})

	t.Run("the UTC fallback for a name Go cannot load differs now", func(t *testing.T) {
		before := time.Now().Unix()
		at, differs := measure(t, "Asia/Kolkata").firstDifference(time.UTC)
		require.True(t, differs)
		require.GreaterOrEqual(t, at, before)
	})

	t.Run("a zone that only differs for part of the year is found", func(t *testing.T) {
		// EST is the abbreviation a New York server reports in winter, and the zone Go loads for it has no daylight saving
		zone := measure(t, "America/New_York")
		est := time.FixedZone("EST", -18000)
		at, differs := zone.firstDifference(est)
		require.True(t, differs)
		require.NotEqual(t, offsetIn(zone.location, at), offsetIn(est, at))
	})
}

func TestSessionTimeZone_MismatchWarning(t *testing.T) {
	old := constants.LoadedStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = old })
	measure := func(t *testing.T, name string) *sessionTimeZone {
		zone, err := measureSessionTimeZone(t.Context(), (&zoneServer{location: loadLocation(t, name), last: maxTimestamp}).client(t))
		require.NoError(t, err)
		return zone
	}

	testCases := []struct {
		name         string
		stateVersion int
		session      string
		legacy       *time.Location
		// want are the parts of the warning that tell the user what is wrong and what to set; none means no warning
		want []string
	}{
		{
			// the system zone IST: Go cannot load the name, so older state renders CDC in UTC
			name:         "a fixed session zone the legacy zone is behind",
			stateVersion: 9,
			session:      "Asia/Kolkata",
			legacy:       time.UTC,
			want: []string{
				"CDC renders TIMESTAMP columns in time zone UTC, but the MySQL session that full refresh and incremental read through renders them at UTC+05:30",
				"5h30m0s behind the value full refresh writes",
				"State version 9 keeps this",
				"set jdbc_url_params.time_zone to '+05:30', with the single quotes",
				"Rows CDC has already written stay as they are",
			},
		},
		{
			name:         "a fixed session zone the legacy zone is ahead of",
			stateVersion: 9,
			session:      "America/Phoenix",
			legacy:       time.UTC,
			want:         []string{"7h0m0s ahead of the value full refresh writes", "set jdbc_url_params.time_zone to '-07:00', with the single quotes"},
		},
		{
			// the system zone EST: Go loads it as a zone without daylight saving, and no offset fits the session
			name:         "a session zone with daylight saving",
			stateVersion: 9,
			session:      "America/New_York",
			legacy:       time.FixedZone("EST", -18000),
			want:         []string{"CDC renders TIMESTAMP columns in time zone EST", "1h0m0s behind the value full refresh writes", "the IANA name of the server's time zone in single quotes"},
		},
		{
			// state version 2 does not read an offset in jdbc_url_params.time_zone
			name:         "state too old for an offset",
			stateVersion: 2,
			session:      "Asia/Kolkata",
			legacy:       time.UTC,
			want:         []string{"State version 2 keeps this", "the IANA name of the server's time zone in single quotes"},
		},
		{
			name:         "the legacy zone is the session's",
			stateVersion: 9,
			session:      "America/New_York",
			legacy:       loadLocation(t, "America/New_York"),
		},
		{
			name:         "the legacy offset is the session's",
			stateVersion: 9,
			session:      "Asia/Kolkata",
			legacy:       time.FixedZone("+05:30", 19800),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			constants.LoadedStateVersion = tc.stateVersion
			warning := measure(t, tc.session).mismatchWarning(tc.legacy)
			if len(tc.want) == 0 {
				require.Empty(t, warning)
				return
			}
			for _, part := range tc.want {
				require.Contains(t, warning, part)
			}
		})
	}
}

func TestMySQL_BinlogTimeZone(t *testing.T) {
	old := constants.LoadedStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = old })

	newYork := loadLocation(t, "America/New_York")
	summer, winter := time.Date(2026, 7, 9, 14, 23, 15, 0, time.UTC).Unix(), time.Date(2026, 1, 9, 15, 23, 15, 0, time.UTC).Unix()
	testCases := []struct {
		name         string
		stateVersion int
		// timeZone is jdbc_url_params.time_zone
		timeZone string
		server   *zoneServer
		// resolved is the zone Setup resolved for state older than sessionTimeZoneStateVersion
		resolved *time.Location
		// wantOffsets are the offsets of the returned zone in summer and in winter
		wantOffsets [2]int
		wantQueries bool
		wantErr     string
	}{
		{
			name:         "the zone is measured from the session",
			stateVersion: sessionTimeZoneStateVersion,
			server:       &zoneServer{location: newYork, last: maxTimestamp},
			wantOffsets:  [2]int{-14400, -18000},
			wantQueries:  true,
		},
		{
			// MySQL resolves the name with its own time zone tables, so the session is still what gets measured
			name:         "a named time zone override is measured too",
			stateVersion: sessionTimeZoneStateVersion,
			timeZone:     "'America/New_York'",
			server:       &zoneServer{location: newYork, last: maxTimestamp},
			wantOffsets:  [2]int{-14400, -18000},
			wantQueries:  true,
		},
		{
			name:         "a fixed offset override is the zone, without a query",
			stateVersion: sessionTimeZoneStateVersion,
			timeZone:     " '+05:30' ",
			server:       &zoneServer{fail: errors.New("no query expected")},
			wantOffsets:  [2]int{19800, 19800},
		},
		{
			name:         "a session that cannot be measured fails the sync instead of falling back",
			stateVersion: sessionTimeZoneStateVersion,
			server:       &zoneServer{fail: errors.New("connection reset")},
			wantQueries:  true,
			wantErr:      "setting jdbc_url_params.time_zone to a fixed offset such as '+05:30' skips the measurement: failed to read the session's UTC offsets: connection reset",
		},
		{
			// the UTC fallback stays for state that already wrote with it, whatever the session renders in
			name:         "older state keeps the zone resolved in Setup",
			stateVersion: sessionTimeZoneStateVersion - 1,
			server:       &zoneServer{location: newYork, last: maxTimestamp},
			resolved:     time.UTC,
			wantOffsets:  [2]int{0, 0},
			wantQueries:  true,
		},
		{
			name:         "older state keeps its zone when the session cannot be measured",
			stateVersion: sessionTimeZoneStateVersion - 1,
			server:       &zoneServer{fail: errors.New("connection reset")},
			resolved:     time.UTC,
			wantOffsets:  [2]int{0, 0},
			wantQueries:  true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			constants.LoadedStateVersion = tc.stateVersion
			m := &MySQL{
				client:      tc.server.client(t),
				config:      &Config{JDBCURLParams: map[string]string{"time_zone": tc.timeZone}},
				effectiveTZ: tc.resolved,
			}
			location, err := m.binlogTimeZone(t.Context())
			require.Equal(t, tc.wantQueries, tc.server.queries > 0, "queries: %d", tc.server.queries)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			if tc.resolved != nil {
				require.Same(t, tc.resolved, location)
			}
			require.Equal(t, tc.wantOffsets, [2]int{offsetIn(location, summer), offsetIn(location, winter)})
		})
	}
}

// What CDC writes for a row has to be what full refresh and incremental write for it. They read a TIMESTAMP
// the way the SQL session renders it, while the binlog carries it as unix seconds, so the two only meet when
// the binlog reader renders in the session's time zone. DATETIME and DATE carry no zone on either side.
func TestMySQL_CDCWritesWhatTheSessionReads(t *testing.T) {
	testutils.UseStateFile(t)
	instant := func(value string) time.Time {
		at, err := time.Parse(time.RFC3339Nano, value)
		require.NoError(t, err)
		return at
	}
	rows := []struct {
		// at is the instant of the TIMESTAMP columns, wall the DATETIME and day the DATE
		at        *time.Time
		wall, day any
	}{
		{at: new(instant("2026-01-09T15:23:15.123456Z")), wall: "2026-01-09 10:23:15.123456", day: "2026-01-09"},
		{at: new(instant("2026-07-09T14:23:15.654321Z")), wall: "2026-07-09 10:23:15.654321", day: "2026-07-09"},
		// either side of New York's clocks going forward: 01:59:59 is followed by 03:00:00
		{at: new(instant("2026-03-08T06:59:59Z")), wall: "2026-03-08 01:59:59", day: "2026-03-08"},
		{at: new(instant("2026-03-08T07:00:00Z")), wall: "2026-03-08 02:30:00", day: "2026-03-08"}, // a wall clock New York skips
		// New York's clocks going back: 01:30 comes twice
		{at: new(instant("2026-11-01T05:30:00Z")), wall: "2026-11-01 01:30:00", day: "2026-11-01"},
		{at: new(instant("2026-11-01T06:30:00Z")), wall: "2026-11-01 01:30:00", day: "2026-11-01"},
		// the ends of the TIMESTAMP range, and a DATETIME outside it on both
		{at: new(instant("1970-01-01T00:00:01Z")), wall: "1969-07-20 20:17:40", day: "1969-07-20"},
		{at: new(instant("2038-01-19T03:14:07Z")), wall: "2099-12-31 23:59:59.999999", day: "2099-12-31"},
		{},
	}
	const summer = int32(2) // the id of the row of 2026-07-09T14:23:15.654321Z

	testCases := []struct {
		name string
		// timeZone is jdbc_url_params.time_zone; the server itself runs in UTC
		timeZone string
		// wantSummer is what both sides write for the summer row: the session's wall clock
		wantSummer string
	}{
		{name: "the server's time zone", wantSummer: "2026-07-09T14:23:15.654321Z"},
		{name: "a time zone with daylight saving", timeZone: "'America/New_York'", wantSummer: "2026-07-09T10:23:15.654321Z"},
		{name: "a time zone whose offset changed in the past", timeZone: "'Asia/Kathmandu'", wantSummer: "2026-07-09T20:08:15.654321Z"},
		{name: "a fixed offset", timeZone: "'+05:30'", wantSummer: "2026-07-09T19:53:15.654321Z"},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			config := testConfig(testhandler.New(t))
			config.UpdateMethod = map[string]any{"initial_wait_time": 120}
			if tc.timeZone != "" {
				config.JDBCURLParams = map[string]string{"time_zone": tc.timeZone}
			}
			m := &MySQL{config: config}
			require.NoError(t, m.Setup(t.Context()))
			t.Cleanup(func() { _ = m.Close() })
			_, err := m.client.ExecContext(t.Context(), "CREATE TABLE events (id int PRIMARY KEY, at_micro timestamp(6) NULL, at_second timestamp NULL, wall datetime(6) NULL, day date NULL)")
			require.NoError(t, err)
			m.SetupState(&types.State{RWMutex: &sync.RWMutex{}, Type: types.GlobalType})
			require.NoError(t, m.PreCDC(t.Context(), []types.StreamInterface{types.NewStream("events", config.Database, nil).Wrap(0)}))

			// The rows are written through a session in UTC, the way an application in another time zone than
			// the reader's writes them. It is also the only way to store the second 01:30 of the night the
			// clocks go back: a session in New York reads that wall clock as the first one.
			writerConfig := *config
			writerConfig.JDBCURLParams = map[string]string{"time_zone": "'+00:00'"}
			writer := &MySQL{config: &writerConfig}
			require.NoError(t, writer.Setup(t.Context()))
			t.Cleanup(func() { _ = writer.Close() })
			for i, row := range rows {
				var atMicro, atSecond any
				if row.at != nil {
					atMicro = row.at.Format("2006-01-02 15:04:05.000000")
					atSecond = row.at.Format(time.DateTime)
				}
				_, err := writer.client.ExecContext(t.Context(), "INSERT INTO events VALUES (?, ?, ?, ?, ?)", i+1, atMicro, atSecond, row.wall, row.day)
				require.NoError(t, err)
			}

			// one string per value, so a difference in zone or precision shows instead of two equal instants
			normalize := func(record map[string]any) map[string]any {
				normalized := make(map[string]any, len(record))
				for column, value := range record {
					if at, ok := value.(time.Time); ok {
						value = at.Format(time.RFC3339Nano)
					}
					normalized[column] = value
				}
				return normalized
			}

			fromBinlog := map[any]map[string]any{}
			_, err = m.StreamChanges(t.Context(), 0, nil, func(_ context.Context, change abstract.CDCChange) error {
				fromBinlog[change.Data["id"]] = normalize(change.Data)
				return nil
			})
			require.NoError(t, err)
			require.NoError(t, m.PostCDC(t.Context(), 0))

			fromSession := map[any]map[string]any{}
			selected, err := m.client.QueryContext(t.Context(), "SELECT * FROM events")
			require.NoError(t, err)
			defer selected.Close()
			for selected.Next() {
				record := make(types.Record)
				_, err := jdbc.MapScan(selected, record, m.dataTypeConverter, mysqlColumnSizer, mysqlColumnTypeName(nil))
				require.NoError(t, err)
				fromSession[record["id"]] = normalize(record)
			}
			require.NoError(t, selected.Err())

			require.Len(t, fromSession, len(rows))
			require.Equal(t, fromSession, fromBinlog)
			require.Equal(t, tc.wantSummer, fromBinlog[summer]["at_micro"])
			require.Equal(t, "2026-07-09T10:23:15.654321Z", fromBinlog[summer]["wall"])
			// the stored instants are the ones written, so the two 01:30s are an hour apart in the table
			var stored []int64
			require.NoError(t, m.client.SelectContext(t.Context(), &stored, "SELECT UNIX_TIMESTAMP(at_second) FROM events WHERE at_second IS NOT NULL ORDER BY id"))
			for i, at := range stored {
				require.Equal(t, rows[i].at.Unix(), at, "row %d", i+1)
			}
		})
	}
}
