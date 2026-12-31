// Package skaidb is a database/sql driver for skaidb.
//
// Import it for its side effect (it registers the "skaidb" driver) and use the
// standard database/sql API — there is nothing new to learn:
//
//	import (
//		"database/sql"
//		_ "github.com/porcupin26/skaidb-go"
//	)
//
//	db, _ := sql.Open("skaidb", "skaidb://user:pass@localhost:7000/?consistency=quorum")
//	rows, _ := db.Query("SELECT id, name FROM users WHERE id = ?", 1)
//
// Placeholders use "?" (the database/sql norm). Pure standard library: no
// third-party dependencies.
package skaidb

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"math/rand"
	"net"
	"net/url"
	"os"
	"reflect"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"
)

func init() { sql.Register("skaidb", &drv{}) }

const (
	consistencyOne    = 0
	consistencyQuorum = 1
	consistencyAll    = 2
)

// modulePath is this module's import path, the key under which the Go
// toolchain records the version it built.
const modulePath = "github.com/porcupin26/skaidb-go"

// driverVersion is what Hello reports to the server (its `drivers` table).
// Derived from the build metadata so it always equals the module version the
// program was built against — never a literal that goes stale.
var driverVersion = versionFromBuildInfo(debug.ReadBuildInfo())

// Version returns the driver's own version as the server sees it in Hello:
// the module version this program was built against ("1.0.0" for v1.0.0,
// a pseudo-version for an untagged commit), or "devel" when the driver is
// the main module or the build carries no module metadata.
func Version() string { return driverVersion }

// versionFromBuildInfo resolves the module version from the toolchain's
// embedded build info: the main module when this package IS the program
// (its own tests, a checkout built directly), otherwise the dependency
// entry, honouring a `replace`. The leading "v" is dropped so the wire
// value matches the other drivers ("1.0.0"), and the toolchain's "(devel)"
// placeholder becomes "devel".
func versionFromBuildInfo(bi *debug.BuildInfo, ok bool) string {
	if !ok || bi == nil {
		return "devel"
	}
	var m *debug.Module
	if bi.Main.Path == modulePath {
		m = &bi.Main
	} else {
		for _, d := range bi.Deps {
			if d.Path == modulePath {
				m = d
				break
			}
		}
	}
	if m == nil {
		return "devel"
	}
	if m.Replace != nil {
		m = m.Replace
	}
	v := strings.TrimPrefix(m.Version, "v")
	if v == "" || v == "(devel)" {
		return "devel"
	}
	return v
}

var nonceCounter uint64

// ---- driver registration --------------------------------------------------

type drv struct{}

// Open implements driver.Driver: parse, then dial. database/sql prefers
// OpenConnector (driver.DriverContext) and only calls this on a driver
// that lacks it; it stays for callers that use the driver value directly.
func (d *drv) Open(dsn string) (driver.Conn, error) {
	cfg, err := parseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return dial(cfg)
}

// OpenConnector implements driver.DriverContext. sql.Open calls it once,
// so the DSN is parsed eagerly and a malformed one fails sql.Open itself
// rather than the first statement; nothing is dialled here. The returned
// *Connector (balance.go) is what the pool dials through from then on.
func (d *drv) OpenConnector(dsn string) (driver.Connector, error) {
	cfg, err := parseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return newConnector(cfg, d), nil
}

type config struct {
	addrs       []string
	user        string
	password    string
	consistency byte
	database    string
	tls         bool
	tlsCA       string
	tlsInsecure bool
	tlsName     string
	// A client certificate + key (PEM files) presented in the TLS
	// handshake: the credential for auth_mechanism=certificate, and
	// harmless otherwise (a server that does not ask ignores it).
	tlsClientCert string
	tlsClientKey  string
	// certAuth selects the EXTERNAL mechanism (PROTOCOL.md §2.4): the TLS
	// client certificate is the credential and no password is exchanged.
	certAuth bool
	// How a Connector balances the pool across members (balance.go).
	lb balance
}

func parseDSN(dsn string) (config, error) {
	// The authority is split by hand: net/url validates the port of ONE
	// host, so a seed list such as `h1,h2:7001,h3` (last seed without a
	// port) fails its parse with "invalid port". Everything after the
	// authority — path and query — is still url.Parse's job, as is the
	// percent-decoding of the credentials.
	rest, ok := strings.CutPrefix(dsn, "skaidb://")
	if !ok {
		return config{}, fmt.Errorf("skaidb: DSN scheme must be skaidb://")
	}
	authority, tail := rest, ""
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		authority, tail = rest[:i], rest[i:]
	}
	hostPart, userinfo := authority, ""
	if at := strings.LastIndex(authority, "@"); at >= 0 {
		userinfo, hostPart = authority[:at]+"@", authority[at+1:]
	}
	u, err := url.Parse("skaidb://" + userinfo + "seeds" + tail)
	if err != nil {
		return config{}, fmt.Errorf("skaidb: bad DSN: %w", err)
	}
	cfg := config{user: "anonymous", consistency: consistencyQuorum}
	userGiven := false
	if u.User != nil {
		cfg.user = u.User.Username()
		userGiven = cfg.user != ""
		if p, ok := u.User.Password(); ok {
			cfg.password = p
		}
	}
	// Seeds: skaidb://user:pass@host1:7000,host2:7000,host3/db . skaidb is
	// leaderless, so any node serves — a seed list is just "somewhere to
	// land", with no primary to discover.
	for _, h := range strings.Split(hostPart, ",") {
		h = strings.TrimSpace(h)
		if h == "" {
			continue
		}
		h, err := withDefaultPort(h)
		if err != nil {
			return config{}, err
		}
		cfg.addrs = append(cfg.addrs, h)
	}
	if len(cfg.addrs) == 0 {
		return config{}, fmt.Errorf("skaidb: DSN has no host")
	}
	// Session database from the URL path: skaidb://host:7000/app
	cfg.database = strings.TrimPrefix(u.Path, "/")
	switch strings.ToLower(u.Query().Get("consistency")) {
	case "one":
		cfg.consistency = consistencyOne
	case "all":
		cfg.consistency = consistencyAll
	case "", "quorum":
		cfg.consistency = consistencyQuorum
	default:
		return config{}, fmt.Errorf("skaidb: bad consistency %q", u.Query().Get("consistency"))
	}
	// TLS. A server with client_tls = required refuses plaintext outright, so
	// without these a cluster is simply unreachable. Any of the three knobs
	// turns TLS on: tls=true, a CA file to verify against, or tls_insecure.
	q := u.Query()
	cfg.tlsCA = q.Get("tls_ca")
	switch strings.ToLower(q.Get("tls_insecure")) {
	case "", "false", "0":
	case "true", "1":
		cfg.tlsInsecure = true
	default:
		return config{}, fmt.Errorf("skaidb: bad tls_insecure %q", q.Get("tls_insecure"))
	}
	switch strings.ToLower(q.Get("tls")) {
	case "", "false", "0":
	case "true", "1":
		cfg.tls = true
	default:
		return config{}, fmt.Errorf("skaidb: bad tls %q", q.Get("tls"))
	}
	// Certificate login (EXTERNAL): the TLS client certificate is the
	// credential, its subject Common Name the username. A username in the
	// DSN must equal that CN; without one the server takes the CN.
	cfg.tlsClientCert = q.Get("tls_client_cert")
	cfg.tlsClientKey = q.Get("tls_client_key")
	if (cfg.tlsClientCert == "") != (cfg.tlsClientKey == "") {
		return config{}, fmt.Errorf("skaidb: tls_client_cert and tls_client_key go together")
	}
	switch strings.ToLower(q.Get("auth_mechanism")) {
	case "", "scram", "password":
	case "certificate", "external", "x509":
		cfg.certAuth = true
		if cfg.tlsClientCert == "" {
			return config{}, fmt.Errorf("skaidb: auth_mechanism=certificate needs tls_client_cert and tls_client_key")
		}
		if !userGiven {
			cfg.user = ""
		}
	default:
		return config{}, fmt.Errorf("skaidb: bad auth_mechanism %q (use scram or certificate)", q.Get("auth_mechanism"))
	}
	cfg.tls = cfg.tls || cfg.tlsCA != "" || cfg.tlsInsecure || cfg.tlsClientCert != ""
	// SNI must match a SAN on the server certificate, which is usually not
	// the address you dialled — skaidb's own certs carry DNS:skaidb.
	cfg.tlsName = q.Get("tls_server_name")
	if cfg.tlsName == "" {
		cfg.tlsName = "skaidb"
	}
	if cfg.lb, err = parseBalancing(q); err != nil {
		return config{}, err
	}
	return cfg, nil
}

// withDefaultPort appends :7000 to a seed that names no port. A bracketed
// IPv6 literal ("[::1]") has a port only after its closing bracket.
func withDefaultPort(h string) (string, error) {
	hasPort := strings.Contains(h, ":")
	if strings.HasPrefix(h, "[") {
		end := strings.Index(h, "]")
		if end < 0 {
			return "", fmt.Errorf("skaidb: bad seed %q", h)
		}
		hasPort = strings.HasPrefix(h[end+1:], ":")
	}
	if !hasPort {
		h += ":7000"
	}
	host, port, err := net.SplitHostPort(h)
	if err != nil {
		return "", fmt.Errorf("skaidb: bad seed %q: %w", h, err)
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 || host == "" {
		return "", fmt.Errorf("skaidb: bad seed %q", h)
	}
	return h, nil
}

// tlsWrap upgrades an established TCP connection to TLS and completes the
// handshake before any protocol byte is written, so a failure here is
// reported as a connect error rather than a mid-handshake protocol error.
func tlsWrap(nc net.Conn, cfg config) (net.Conn, error) {
	tcfg := &tls.Config{ServerName: cfg.tlsName}
	if cfg.tlsInsecure {
		// Encrypts, but authenticates nothing: a man in the middle can
		// present any certificate. For development against a self-signed
		// node only — pass tls_ca in anything that matters.
		tcfg.InsecureSkipVerify = true
	} else if cfg.tlsCA != "" {
		pem, err := os.ReadFile(cfg.tlsCA)
		if err != nil {
			return nil, callerFault{fmt.Errorf("skaidb: cannot read tls_ca %q: %w", cfg.tlsCA, err)}
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, callerFault{fmt.Errorf("skaidb: no certificates found in tls_ca %q", cfg.tlsCA)}
		}
		tcfg.RootCAs = pool
	}
	if cfg.tlsClientCert != "" {
		pair, err := tls.LoadX509KeyPair(cfg.tlsClientCert, cfg.tlsClientKey)
		if err != nil {
			return nil, callerFault{fmt.Errorf("skaidb: cannot load tls_client_cert/tls_client_key: %w", err)}
		}
		tcfg.Certificates = []tls.Certificate{pair}
	}
	tc := tls.Client(nc, tcfg)
	if err := tc.Handshake(); err != nil {
		return nil, fmt.Errorf("skaidb: TLS handshake failed: %w", err)
	}
	return tc, nil
}

// ---- connection ------------------------------------------------------------

type preparedStmt struct {
	id      uint32
	nparams int
}

type conn struct {
	redial      func(context.Context) (driver.Conn, error)
	settings    [3]string
	nc          net.Conn
	consistency byte
	closed      bool
	// Written by the context watcher goroutine (see applyContext) while the
	// owning goroutine may be reading it, so it is atomic.
	broken   atomic.Bool
	prepared map[string]preparedStmt
	// True from a streamed result set's RowsHeader until its rows are closed.
	// PROTOCOL.md §3.4: the connection is busy for the whole stream, so no
	// other request may be sent on it until RowsEnd or Error.
	//
	// A flag that rejects the second caller rather than a mutex held for the
	// stream's duration: database/sql lets two goroutines share one *sql.Conn
	// and takes its per-connection lock per CALL, not per stream, so a mutex
	// here would simply park the second goroutine until the rows were closed
	// — forever, if their owner never closes them. Interleaving two
	// statements on one socket is a programming error, and an error names it;
	// a deadlock does not. Atomic because those two goroutines are the point.
	streaming atomic.Bool
	// Consistency for the statement in flight: the connection default unless
	// a context override is set for this call (see WithConsistency).
	// database/sql runs one statement at a time per connection, so a plain
	// field is enough.
	stmtLevel byte
	// The Connector that dialled this connection and the member it reached
	// (both nil outside one: drv.Open). Told each round trip's latency and
	// each transport failure, and asked whether the connection may stay in
	// the pool. Set before database/sql sees the connection, replaced together on a stop refusal.
	lb     *Connector
	member *member
	// Set by the context watcher when the caller cancelled: the I/O error
	// that follows is the caller's doing, not a member failure.
	cancelled atomic.Bool
	// The session database: home is the pool's — the DSN's, entered on every
	// dial, or the one every session starts in (defaultDatabase) when the
	// DSN names none; database is where the session is as far as the driver
	// can tell — home, until a USE the server accepted went by (see
	// noteUse). ResetSession takes a connection that differs back to home
	// before the pool hands it to its next borrower.
	home, database string
	// Session settings a statement on this connection left in force, as far
	// as the driver can tell (see note): a SET CONSISTENCY override, a SET
	// SCAN BUDGET, a SET SEARCH WAIT ON. A pool's connection has none, so
	// ResetSession clears them before the next borrower gets it.
	consistencyOverride, scanBudget, searchWait bool
	// A transaction is open on the session, as far as the driver can tell: a
	// statement that begins with BEGIN was accepted and no COMMIT or
	// ROLLBACK has been answered since (see note). The pool has no use for
	// such a connection: IsValid.
	inTx bool
	// Result sets handed to database/sql and not closed yet. While there is
	// one, the connection is pinned — a *sql.Conn whose owner is still
	// reading rows, or has left them open — and database/sql cannot close
	// it: see transportErr.
	results atomic.Int32
}

// IsValid implements driver.Validator: database/sql asks before putting a
// connection back into the pool, so a socket broken by a transport error is
// discarded instead of failing the next caller — and so is a connection
// whose member the Connector has ejected, seen not ready or dropped. The
// replacement is dialled through the Connector, which walks the members —
// that is where failover and rebalancing happen.
//
// And so is a connection that comes back with a transaction open — a BEGIN
// sent through the *sql.DB, a *sql.Conn closed between its BEGIN and its
// COMMIT. Its next borrower's statements would run inside that transaction,
// invisible to every other session and never committed; closing the
// connection is what ends the transaction on the server, there and then.
func (c *conn) IsValid() bool {
	return !c.closed && !c.broken.Load() && !c.inTx && (c.lb == nil || c.lb.keep(c))
}

// ResetSession implements driver.SessionResetter: database/sql calls it
// before reusing an idle connection, so one whose member left the rotation
// while it sat idle is closed (driver.ErrBadConn) instead of handed out, and
// the statement runs on another connection.
//
// It is also where a connection is put back in the pool's own session state.
// What a statement sets on its session is that one connection's: the
// borrower that sent it — on a *sql.Conn it held, or through the *sql.DB —
// left this connection, and no other, changed, and the next borrower's
// statements would run in a database the pool was not opened on, at a
// consistency they did not ask for, under a scan budget that refuses them,
// or with every write waiting until it is searchable. So what the borrower changed is undone first, and only that — a
// borrower that changed nothing costs no round trip:
//
//   - the pool's database is entered again: the DSN's, or `default` when the
//     DSN names none, which is where every other connection of such a pool
//     is and where the one dialled after a restart will be;
//   - a scan budget is cleared (SET SCAN BUDGET DEFAULT);
//   - a search wait is cleared (SET SEARCH WAIT DEFAULT);
//   - a consistency override is cleared (SET CONSISTENCY DEFAULT; a server
//     before 0.349 does not have it).
//
// A connection that cannot be put back is closed rather than handed out.
func (c *conn) ResetSession(ctx context.Context) error {
	if !c.IsValid() {
		return driver.ErrBadConn
	}
	if c.closedWhileIdle() != nil {
		// Found before the pool hands it out: a *sql.Conn gets a connection
		// that works, where database/sql would give it no second one.
		c.retire()
		return driver.ErrBadConn
	}
	var back []string
	if c.database != c.home {
		back = append(back, useSQL(c.home))
	}
	if c.scanBudget {
		back = append(back, "SET SCAN BUDGET DEFAULT")
	}
	if c.searchWait {
		back = append(back, "SET SEARCH WAIT DEFAULT")
	}
	if c.consistencyOverride {
		back = append(back, "SET CONSISTENCY DEFAULT")
	}
	if len(back) == 0 {
		return nil
	}
	finish := c.applyContext(ctx)
	for _, statement := range back {
		// Each is noted like any statement the server accepts (exec), which
		// is what marks the connection as back where it belongs.
		if _, err := c.exec(statement); err != nil {
			_ = finish(err)
			return driver.ErrBadConn
		}
	}
	if finish(nil) != nil {
		return driver.ErrBadConn
	}
	return nil
}

// defaultDatabase is the database every session starts in: where a
// connection is when nothing has entered another, and the home of a pool
// whose DSN names none.
const defaultDatabase = "default"

const stop = serverReply("server is stopping (not applied; safe to retry)")

// Only the exact refusal before dispatch is replayable. ErrBadConn would
// give database/sql control of the retry count and lose pinned sessions.
// Run outside applyContext so the old cancel watcher has already stopped.
func retryStop[T any](ctx context.Context, c *conn, run func() (T, error)) (T, error) {
	pinned := c.inTx
	result, err := run()
	if err != stop {
		return result, err
	}
	c.retire()
	if pinned || c.inTx {
		return result, err
	}
	dialAgain := c.redial
	if c.lb != nil {
		c.observeFailure()
		dialAgain = c.lb.Connect
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if dialAgain == nil || ctx.Err() != nil {
		return result, err
	}
	raw, e := dialAgain(ctx)
	if e != nil {
		return result, err
	}
	next := raw.(*conn)
	// Restore the session before replacing the socket. Prepared ids are
	// connection-local, so every statement must use the new cache.
	finish := next.applyContext(ctx)
	if next.database != c.database {
		_, e = next.exec(useSQL(c.database))
	}
	for _, sqlText := range c.settings {
		if e == nil && sqlText != "" {
			_, e = next.exec(sqlText)
		}
	}
	if finish(e) != nil || ctx.Err() != nil {
		next.Close()
		return result, err
	}
	if c.lb != nil {
		c.lb.released(c.member)
	}
	c.nc, c.member, c.prepared = next.nc, next.member, next.prepared
	c.broken.Store(false)
	result, err = run()
	if err == stop {
		c.retire()
	}
	return result, err
}

// newConn is a connection in the state a session starts in.
func newConn(nc net.Conn, consistency byte) *conn {
	return &conn{nc: nc, consistency: consistency, stmtLevel: consistency,
		prepared: map[string]preparedStmt{}, home: defaultDatabase, database: defaultDatabase}
}

// useSQL is the statement that enters database name.
func useSQL(name string) string {
	return `USE "` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// note keeps track of the session: the server answered sqlText — with
// success (ok), or with an error — and if it is a statement that changes
// the session, as far as the driver reads them (sessionStatement), the
// connection is no longer as the pool hands it out, or is so again.
//
// Only a statement the server accepted changes anything, with one
// exception: a COMMIT or a ROLLBACK ends the transaction whatever the
// answer. A COMMIT that is refused — as a conflict, say — has ended its
// transaction too (PROTOCOL.md §6 rule 6).
func (c *conn) note(kind sessionKind, database, sqlText string, ok bool) {
	if kind == transactionCommit || kind == transactionRollback {
		c.inTx = false
		return
	}
	if !ok {
		return
	}
	switch kind {
	case useDatabase:
		c.database = database
	case consistencySet:
		c.consistencyOverride = true
		c.settings[0] = sqlText
	case consistencyCleared:
		c.consistencyOverride = false
		c.settings[0] = ""
	case scanBudgetSet:
		c.scanBudget = true
		c.settings[1] = sqlText
	case scanBudgetCleared:
		c.scanBudget = false
		c.settings[1] = ""
	case searchWaitSet:
		c.searchWait = true
		c.settings[2] = sqlText
	case searchWaitCleared:
		c.searchWait = false
		c.settings[2] = ""
	case transactionBegin:
		c.inTx = true
	}
}

// endLost answers the COMMIT or ROLLBACK of a transaction whose connection
// is gone: found gone before the statement was sent (cause is nil then, or
// says so — driver.ErrBadConn, errNotSent), or lost under it (cause is what
// the statement returned). answered is false for anything else, and err is
// then cause as it came.
//
// A transaction lives on the connection that began it (PROTOCOL.md §6
// rule 7): the server dropped it with the session, and nothing of it is to
// be sent anywhere else. So its owner ends it here, on the connection
// object, and neither statement is written:
//
//   - ROLLBACK succeeds. What it asks for has happened.
//   - COMMIT fails, and says that the connection was lost and nothing was
//     committed — unless it was the COMMIT itself that left and was never
//     answered: then the outcome is not known, and cause, the mid-statement
//     loss, says exactly that.
//
// Either way the transaction is over as far as this connection is
// concerned: the next statement on it is one on a retired connection, no
// more.
func (c *conn) endLost(kind sessionKind, cause error) (answered bool, err error) {
	if !c.inTx || !c.broken.Load() || kind != transactionCommit && kind != transactionRollback {
		return false, cause
	}
	sent := cause != nil && !errors.Is(cause, driver.ErrBadConn) && !errors.Is(cause, errNotSent)
	c.inTx = false
	switch {
	case kind == transactionRollback:
		return true, nil
	case sent:
		return true, cause
	case c.results.Load() > 0:
		// Not driver.ErrBadConn while a result set is open: see transportErr.
		return true, errTxLost
	}
	return true, errNotCommitted
}

// sessionKind is what a statement does to the session it runs in.
type sessionKind uint8

const (
	otherStatement      sessionKind = iota // nothing the driver keeps track of
	useDatabase                            // USE [DATABASE] <name>
	consistencySet                         // SET CONSISTENCY ONE | QUORUM | ALL
	consistencyCleared                     // SET CONSISTENCY DEFAULT
	scanBudgetSet                          // SET SCAN BUDGET ROWS <n> … | BYTES <n> …
	scanBudgetCleared                      // SET SCAN BUDGET DEFAULT
	searchWaitSet                          // SET SEARCH WAIT ON
	searchWaitCleared                      // SET SEARCH WAIT OFF | DEFAULT
	transactionBegin                       // BEGIN …
	transactionCommit                      // COMMIT [TRANSACTION]
	transactionRollback                    // ROLLBACK [TRANSACTION]
)

// sessionStatement reads sqlText as one statement that changes its session:
//
//   - a USE (and the database it names);
//   - a statement whose first words are SET CONSISTENCY or SET SCAN BUDGET,
//     which clears the setting when the next word is DEFAULT and sets one
//     otherwise;
//   - a statement whose first words are SET SEARCH WAIT, which sets the
//     wait when the next word is ON and clears it otherwise (OFF, DEFAULT);
//   - a statement whose first word is BEGIN — BEGIN, BEGIN TRANSACTION,
//     BEGIN ATOMIC … — which opens a transaction;
//   - exactly COMMIT [TRANSACTION] or ROLLBACK [TRANSACTION], behind one
//     semicolon at most, which ends one.
//
// Of a SET and a BEGIN the driver reads no further than those words: once
// the server has accepted the statement, it is one statement and well
// formed. A COMMIT or a ROLLBACK counts when the server refuses it too, so
// those are read to their end — `COMMIT WORK` is a parse error to the
// server, and leaves the transaction open. Words are read as the server's
// lexer reads them (skipBlank, sqlWord), and the ones that are names to it,
// not keywords — CONSISTENCY, SCAN, BUDGET, SEARCH, WAIT, ON, OFF,
// DEFAULT — may be written in double quotes. Anything else is
// otherStatement.
func sessionStatement(sqlText string) (kind sessionKind, database string) {
	// Every statement the server accepts comes through here; all but a
	// handful leave at their first word.
	start := skipBlank(sqlText)
	first, rest, ok := sqlWord(start)
	if !ok {
		return otherStatement, ""
	}
	switch {
	case strings.EqualFold(first, "USE"):
		if database, ok := parseUse(start); ok {
			return useDatabase, database
		}
	case strings.EqualFold(first, "BEGIN"):
		return transactionBegin, ""
	case strings.EqualFold(first, "COMMIT"), strings.EqualFold(first, "ROLLBACK"):
		rest = skipBlank(rest)
		if word, after, ok := sqlWord(rest); ok && strings.EqualFold(word, "TRANSACTION") {
			rest = skipBlank(after)
		}
		if skipBlank(strings.TrimPrefix(rest, ";")) != "" {
			break
		}
		if first[0]|0x20 == 'c' {
			return transactionCommit, ""
		}
		return transactionRollback, ""
	case strings.EqualFold(first, "SET"):
		word, rest := sqlName(rest)
		switch {
		case strings.EqualFold(word, "CONSISTENCY"):
			switch level, _ := sqlName(rest); {
			case strings.EqualFold(level, "DEFAULT"):
				return consistencyCleared, ""
			case level != "":
				return consistencySet, ""
			}
		case strings.EqualFold(word, "SCAN"):
			if word, rest = sqlName(rest); !strings.EqualFold(word, "BUDGET") {
				break
			}
			switch limit, _ := sqlName(rest); {
			case strings.EqualFold(limit, "DEFAULT"):
				return scanBudgetCleared, ""
			case limit != "":
				return scanBudgetSet, ""
			}
		case strings.EqualFold(word, "SEARCH"):
			if word, rest = sqlName(rest); !strings.EqualFold(word, "WAIT") {
				break
			}
			switch wait, _ := sqlName(rest); {
			case strings.EqualFold(wait, "ON"):
				return searchWaitSet, ""
			case wait != "":
				return searchWaitCleared, ""
			}
		}
	}
	return otherStatement, ""
}

// sqlName cuts the next word off s, behind whatever blank precedes it: a
// bare word, or one in double quotes — the server takes a quoted name
// wherever a word of a statement is not a keyword of the language. "" when
// no word comes next.
func sqlName(s string) (word, rest string) {
	s = skipBlank(s)
	if strings.HasPrefix(s, `"`) {
		if end := strings.IndexByte(s[1:], '"'); end > 0 {
			return s[1 : 1+end], s[2+end:]
		}
		return "", s
	}
	word, rest, _ = sqlWord(s)
	return word, rest
}

// parseUse reads sqlText as exactly one `USE [DATABASE] <name>` statement:
// the name bare (letters, digits, underscores) or in double quotes with ""
// for a quote inside, and an optional trailing semicolon. Whitespace and
// `--` comments are skipped as the server skips them (skipBlank), so
// `USE app -- the app database` is a USE like any other, and so is one whose
// blanks are not U+0020. Anything else — a second statement, a name it
// cannot read — is not a USE as far as the driver is concerned.
func parseUse(sqlText string) (name string, ok bool) {
	// Every statement the server accepts comes through here, and all but a
	// USE leave at their first word.
	first, rest, ok := sqlWord(skipBlank(sqlText))
	if !ok || !strings.EqualFold(first, "USE") {
		return "", false
	}
	rest = skipBlank(rest)
	// DATABASE is the optional keyword only when a name follows it; alone,
	// it is the name.
	if word, after, ok := sqlWord(rest); ok && strings.EqualFold(word, "DATABASE") {
		if after = skipBlank(after); after != "" && after[0] != ';' {
			rest = after
		}
	}
	if strings.HasPrefix(rest, `"`) {
		name, rest, ok = quotedName(rest)
	} else {
		name, rest, ok = sqlWord(rest)
	}
	if !ok {
		return "", false
	}
	// The statement ends here, behind one semicolon at most, or it is not
	// one the driver reads.
	if skipBlank(strings.TrimPrefix(skipBlank(rest), ";")) != "" {
		return "", false
	}
	return name, true
}

// skipBlank drops from the front of s what the server skips between two
// tokens: whitespace — the ASCII blanks, vertical tab and form feed
// included, and every Unicode space (a no-break space pasted in with the
// statement is one) — and `--` comments, each to the end of its line.
func skipBlank(s string) string {
	for s != "" {
		switch c := s[0]; {
		case c == ' ' || '\t' <= c && c <= '\r':
			s = s[1:]
		case c == '-' && strings.HasPrefix(s, "--"):
			end := strings.IndexByte(s, '\n')
			if end < 0 {
				return ""
			}
			s = s[end+1:]
		case c >= utf8.RuneSelf:
			r, size := utf8.DecodeRuneInString(s)
			if !unicode.IsSpace(r) {
				return s
			}
			s = s[size:]
		default:
			return s
		}
	}
	return s
}

// sqlWord cuts a bare word — a keyword, or a name written without quotes —
// off the front of s: letters, digits and underscores, the letters and
// digits of any script.
func sqlWord(s string) (word, rest string, ok bool) {
	i := 0
	for i < len(s) {
		c := s[i]
		if c < utf8.RuneSelf {
			if c != '_' && !('a' <= c|0x20 && c|0x20 <= 'z') && !('0' <= c && c <= '9') {
				break
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if !unicode.IsLetter(r) && !unicode.IsNumber(r) && !unicode.Is(unicode.Other_Alphabetic, r) {
			break
		}
		i += size
	}
	return s[:i], s[i:], i > 0
}

// quotedName cuts a name in double quotes off the front of s, which starts
// at the opening quote; "" inside stands for one quote.
func quotedName(s string) (name, rest string, ok bool) {
	var b strings.Builder
	for i := 1; i < len(s); i++ {
		switch {
		case s[i] != '"':
			b.WriteByte(s[i])
		case i+1 < len(s) && s[i+1] == '"':
			b.WriteByte('"')
			i++
		default: // the closing quote
			return b.String(), s[i+1:], b.Len() > 0
		}
	}
	return "", "", false
}

// roundTrip writes one request frame and reads the first frame of its
// answer; sent reports whether the request reached the wire. The time
// between the two is the round trip a balancing Connector averages per
// member, and a transport failure counts against the member.
func (c *conn) roundTrip(req []byte) (frame []byte, sent bool, err error) {
	if c.broken.Load() {
		return nil, false, errRetired
	}
	if err := c.closedWhileIdle(); err != nil {
		return nil, false, err
	}
	start := time.Now()
	if err := c.writeFrame(req); err != nil {
		c.observeFailure()
		return nil, false, err
	}
	if frame, err = c.readFrame(); err != nil {
		c.observeFailure()
		return nil, true, err
	}
	if c.lb != nil {
		c.lb.observe(c.member, time.Since(start))
	}
	return frame, true, nil
}

// closedWhileIdle looks at the socket before a request is written, and
// reports why the connection cannot take one: the server closed it, or reset
// it, while it sat idle — a restart, a failover, an idle timeout.
//
// The write alone does not tell. To a socket whose peer is gone it succeeds
// — across a real network the reset it provokes comes back later — and only
// the read of the answer fails, when the request has left and nobody can say
// whether it ran: an error for the caller, once per idle connection, after
// every restart. Seen before the write, the loss costs nothing: nothing was
// sent, so the statement is safe to run on another connection, which is what
// database/sql does with driver.ErrBadConn.
//
// The look is one non-blocking read (peerClosed): no round trip, no wait.
// Every request starts at a frame boundary, where the server has nothing to
// say, so it is made before each of them and when the pool is about to hand
// the connection out (ResetSession); a stream in flight never comes through
// here. Under TLS it is the socket that is looked at, not the decrypted
// stream. A connection found closed is not a failure of its member: it says
// that the connection ended, not that the member is unwell — the dial that
// follows finds that out.
func (c *conn) closedWhileIdle() error {
	nc := c.nc
	if tc, ok := nc.(*tls.Conn); ok {
		nc = tc.NetConn()
	}
	err := peerClosed(nc)
	if err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		// A deadline that has run out says nothing about the peer: the write
		// that follows fails on it, as it did before there was a look.
		return nil
	}
	return fmt.Errorf("skaidb: the server closed the connection while it was idle: %w", err)
}

// observeFailure tells the Connector a transport failure hit this
// connection's member, unless the caller's own cancellation caused it.
func (c *conn) observeFailure() {
	if c.lb != nil && !c.cancelled.Load() {
		c.lb.failed(c.member)
	}
}

// transportErr classifies a mid-statement I/O failure.
//
// `sent` says whether the request reached the wire. If it did NOT, the server
// cannot have executed anything, so returning driver.ErrBadConn is safe and
// database/sql transparently retries the statement on a fresh connection —
// which re-dials and may land on a different node. If it DID, the statement's
// fate is unknown: it may have been applied and only the reply lost. Retrying
// then could double-apply a non-idempotent write (an UPDATE ... SET n = n + 1
// is not an upsert), so the error is surfaced to the caller instead. The
// connection is retired either way.
func (c *conn) transportErr(err error, sent bool) error {
	if err == errRetired {
		return err
	}
	c.retire()
	if !sent {
		if c.results.Load() > 0 {
			// driver.ErrBadConn makes database/sql close a *sql.Conn on the
			// spot, and that close waits for every *sql.Rows open on it —
			// for good, when the caller is the goroutine reading them, one
			// statement per row. It would buy nothing here either: only a
			// pinned connection runs a statement with a result set open,
			// and database/sql does not retry on those.
			return fmt.Errorf("%w: %w", errNotSent, err)
		}
		return driver.ErrBadConn
	}
	return fmt.Errorf("skaidb: connection lost mid-statement (statement may or may not have applied): %w", err)
}

// errNotSent is driver.ErrBadConn's stand-in while a result set is open on
// the connection (transportErr): the same fact — the connection is gone and
// the statement never left — without the meaning database/sql gives the
// other.
var errNotSent = errors.New("skaidb: connection lost before the statement was sent")

// retire takes the connection out of use for good: it is marked broken, so
// database/sql discards it (IsValid), and its socket is closed there and
// then. The server ends the session when the socket closes — and with it a
// transaction the session had open, and the rows that transaction claimed —
// rather than when database/sql gets round to closing the connection, which
// for a pinned *sql.Conn is whenever its owner does.
func (c *conn) retire() {
	c.broken.Store(true)
	nc := c.nc
	if tc, ok := nc.(*tls.Conn); ok {
		// Without TLS's closing alert: the connection failed part-way, and
		// writing to a peer that has stopped reading could wait.
		nc = tc.NetConn()
	}
	_ = nc.Close()
}

// errRetired answers a statement on a connection that was retired earlier:
// only a pinned *sql.Conn can send one, the pool never hands a retired
// connection out. Nothing is written — the socket is closed, and before it
// was, the reply to the statement that failed could still have been on its
// way, to be read as the answer to this one.
//
// It is deliberately not driver.ErrBadConn: that makes database/sql close
// the *sql.Conn on the spot, which waits for every *sql.Rows still open on
// it — forever, when the caller is the goroutine reading them.
var errRetired = errors.New("skaidb: connection is retired: an earlier statement on it failed or was cancelled part-way and its socket is closed — nothing was sent")

// dial tries the seeds until one connects AND authenticates, so a node that
// accepts TCP but is unhealthy does not swallow the attempt. The order is
// shuffled per dial: database/sql opens connections on demand, so shuffling
// spreads a pool across the cluster instead of piling it on the first seed.
func dial(cfg config) (*conn, error) {
	order := make([]string, len(cfg.addrs))
	copy(order, cfg.addrs)
	rand.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	var lastErr error
	for _, addr := range order {
		c, err := dialOne(cfg, addr)
		if err == nil {
			return c, nil
		}
		lastErr = err
	}
	return nil, fmt.Errorf("skaidb: no reachable endpoint in %v: %w", cfg.addrs, lastErr)
}

func dialOne(cfg config, addr string) (*conn, error) {
	return dialOneDeadline(cfg, addr, time.Time{})
}

// dialOneDeadline is dialOne with a deadline on the whole dial — TCP, TLS,
// handshake, USE — left set on the connection (the Connector's probes and
// discovery refreshes, which must not hang). A zero deadline is none.
func dialOneDeadline(cfg config, addr string, deadline time.Time) (*conn, error) {
	timeout := 10 * time.Second
	if !deadline.IsZero() {
		timeout = min(timeout, time.Until(deadline))
	}
	nc, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, fmt.Errorf("skaidb: connect failed: %w", err)
	}
	if !deadline.IsZero() {
		_ = nc.SetDeadline(deadline)
	}
	if tcp, ok := nc.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	if cfg.tls {
		tc, err := tlsWrap(nc, cfg)
		if err != nil {
			nc.Close()
			return nil, err
		}
		nc = tc
	}
	c := newConn(nc, cfg.consistency)
	c.redial = func(context.Context) (driver.Conn, error) { return dial(cfg) }
	var herr error
	if cfg.certAuth {
		herr = c.handshakeCertificate(cfg.user)
	} else {
		herr = c.handshake(cfg.user, cfg.password)
	}
	if herr != nil {
		nc.Close()
		return nil, herr
	}
	c.sendHello()
	// Session database from the DSN path (skaidb://host:port/app). USE is
	// per-connection session state, so it must run on every dial — including
	// the ones database/sql makes to grow the pool, which is exactly why this
	// belongs here and not in the caller.
	if cfg.database != "" {
		c.home = cfg.database
		if _, err := c.exec(useSQL(cfg.database)); err != nil {
			nc.Close()
			if !c.broken.Load() {
				// The server refused the database: the caller's problem,
				// not the member's.
				err = callerFault{err}
			}
			return nil, err
		}
	}
	return c, nil
}

// sendHello self-identifies best-effort: it fills the server's `drivers`
// table client_name/client_version columns. An old server answers the
// unknown opcode with an error frame, which is ignored — identity is
// telemetry, never load-bearing.
func (c *conn) sendHello() {
	name := []byte("go")
	ver := []byte(driverVersion)
	req := make([]byte, 0, 1+4+len(name)+4+len(ver))
	req = append(req, 8)
	var l [4]byte
	binary.LittleEndian.PutUint32(l[:], uint32(len(name)))
	req = append(req, l[:]...)
	req = append(req, name...)
	binary.LittleEndian.PutUint32(l[:], uint32(len(ver)))
	req = append(req, l[:]...)
	req = append(req, ver...)
	if err := c.writeFrame(req); err != nil {
		return
	}
	_, _ = c.readFrame()
}

func (c *conn) writeFrame(payload []byte) error {
	var head [4]byte
	binary.BigEndian.PutUint32(head[:], uint32(len(payload)))
	if _, err := c.nc.Write(head[:]); err != nil {
		return err
	}
	_, err := c.nc.Write(payload)
	return err
}

func (c *conn) readFrame() ([]byte, error) {
	var head [4]byte
	if _, err := io.ReadFull(c.nc, head[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(head[:])
	buf := make([]byte, n)
	if _, err := io.ReadFull(c.nc, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func (c *conn) handshake(user, password string) error {
	clientNonce := fmt.Sprintf("go%d.%d", time.Now().UnixNano()&0xffff, atomic.AddUint64(&nonceCounter, 1))

	start := []byte{10}
	start = appendStr(start, user)
	start = appendStr(start, clientNonce)
	if err := c.writeFrame(start); err != nil {
		return err
	}

	r := &reader{buf: mustFrame(c.readFrame())}
	if r.err == nil && r.u8() != 11 {
		return fmt.Errorf("skaidb: bad handshake challenge")
	}
	salt := r.blob()
	iterations := r.u32()
	serverNonce := r.text()
	if r.err != nil {
		return fmt.Errorf("skaidb: handshake decode: %w", r.err)
	}

	authMessage := scramAuthMessage(user, clientNonce, serverNonce, salt, iterations)
	proof, expected := scramProof(password, salt, iterations, authMessage)
	if err := c.writeFrame(append([]byte{12}, proof...)); err != nil {
		return err
	}

	r = &reader{buf: mustFrame(c.readFrame())}
	if r.err != nil {
		return r.err
	}
	if r.u8() != 13 {
		return fmt.Errorf("skaidb: bad handshake outcome")
	}
	if r.u8() == 1 {
		serverSig := r.take(32)
		if r.err != nil {
			return fmt.Errorf("skaidb: handshake decode: %w", r.err)
		}
		if password != "" {
			if subtle.ConstantTimeCompare(serverSig, expected) != 1 {
				return fmt.Errorf("skaidb: server signature mismatch (mutual auth failed)")
			}
		}
		return nil
	}
	return fmt.Errorf("skaidb: authentication denied: %s", r.text())
}

// scramAuthMessage builds the SCRAM auth message both sides sign
// (PROTOCOL.md §2.1): the fields NUL-joined, the salt as lowercase hex.
func scramAuthMessage(user, clientNonce, serverNonce string, salt []byte, iterations uint32) []byte {
	return []byte(strings.Join(
		[]string{user, clientNonce, serverNonce, hex.EncodeToString(salt), strconv.FormatUint(uint64(iterations), 10)},
		"\x00"))
}

// scramProof computes the client proof sent in AuthFinish and the server
// signature a genuine server answers with (PROTOCOL.md §2.1, §2.2).
func scramProof(password string, salt []byte, iterations uint32, authMessage []byte) (proof, serverSig []byte) {
	salted := pbkdf2SHA256([]byte(password), salt, int(iterations), 32)
	clientKey := hmacSHA256(salted, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)
	clientSig := hmacSHA256(storedKey[:], authMessage)
	proof = make([]byte, 32)
	for i := range proof {
		proof[i] = clientKey[i] ^ clientSig[i]
	}
	return proof, hmacSHA256(hmacSHA256(salted, []byte("Server Key")), authMessage)
}

// handshakeCertificate authenticates with the EXTERNAL mechanism
// (PROTOCOL.md §2.4): the TLS client certificate is the credential, so
// AuthStart carries the username (empty, or the certificate's CN), an empty
// client nonce and mechanism byte 2, and the server answers AuthOutcome at
// once. The 32-byte signature of a successful outcome is zeros and is not
// verified: TLS already authenticated the server.
func (c *conn) handshakeCertificate(user string) error {
	if _, ok := c.nc.(*tls.Conn); !ok {
		return callerFault{fmt.Errorf("skaidb: certificate authentication needs TLS with a client certificate")}
	}
	return c.externalAuth(user)
}

// externalAuth is the EXTERNAL exchange itself, separate from the TLS
// precondition so it can be exercised over any transport.
func (c *conn) externalAuth(user string) error {
	start := appendStr(appendStr([]byte{10}, user), "")
	start = append(start, 2)
	if err := c.writeFrame(start); err != nil {
		return err
	}
	frame, err := c.readFrame()
	if err != nil {
		return fmt.Errorf("skaidb: certificate authentication: %w", err)
	}
	r := &reader{buf: frame}
	if r.u8() != 13 || r.err != nil {
		return fmt.Errorf("skaidb: bad handshake outcome")
	}
	switch r.u8() {
	case 1:
		_ = r.take(32)
		if r.err != nil {
			return fmt.Errorf("skaidb: handshake decode: %w", r.err)
		}
		return nil
	case 0:
		return fmt.Errorf("skaidb: authentication denied: %s", r.text())
	}
	return fmt.Errorf("skaidb: bad handshake outcome")
}

// ---- database/sql/driver interfaces ---------------------------------------

func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return &stmt{c: c, query: query, n: strings.Count(stripStrings(query), "?")}, nil
}

func (c *conn) Close() error {
	if c.closed {
		return nil
	}
	c.closed = true
	if c.lb != nil {
		c.lb.released(c.member)
	}
	err := c.nc.Close()
	if c.broken.Load() {
		return nil // retire closed the socket already
	}
	return err
}

// database/sql's own transaction API (db.Begin / db.BeginTx, *sql.Tx) is not
// wired to the server's transactions: sql.TxOptions has no place for the
// opening statement a cluster needs (BEGIN ATOMIC …). Transaction and
// TransactionConn (transaction.go) are the way in, or BEGIN … COMMIT sent as
// statements on one *sql.Conn. Callers match on this message, so its text
// stays as it is.
func (c *conn) Begin() (driver.Tx, error) {
	return nil, fmt.Errorf("skaidb: transactions are not supported")
}

// CheckNamedValue decides how an argument reaches the wire. database/sql's
// default converter reduces every argument to its small driver.Value set
// (int64, float64, bool, []byte, string, time.Time, nil) — and rejects
// slices and maps outright, so an array or a document could never be bound.
// Composites are therefore accepted here as they are, for the typed path to
// encode. Everything else is handed back with driver.ErrSkip so the default
// converter still runs: that is what turns a uint8 or a named int into an
// int64, dereferences pointers, and calls driver.Valuer (sql.NullString and
// friends). A Valuer is unwrapped first so that one returning a slice or a
// map is bound as a composite rather than refused as a "non-Value".
func (c *conn) CheckNamedValue(nv *driver.NamedValue) error {
	if vr, ok := nv.Value.(driver.Valuer); ok {
		v, err := vr.Value()
		if err != nil {
			return err
		}
		nv.Value = v
	}
	if isComposite(nv.Value) {
		return nil
	}
	return driver.ErrSkip
}

// isComposite reports whether v binds as an Array or a Document: any slice
// or array other than a byte slice, or any map — through pointers.
func isComposite(v any) bool {
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return false
		}
		rv = rv.Elem()
	}
	switch rv.Kind() {
	case reflect.Slice:
		return rv.Type().Elem().Kind() != reflect.Uint8
	case reflect.Array, reflect.Map:
		return true
	}
	return false
}

// streamKey marks a context as requesting streamed delivery.
type streamKey struct{}

// WithStreaming marks ctx so QueryContext streams the result instead of
// buffering it: the client holds one chunk rather than the whole set. Use it
// for exports and large scans.
//
//	rows, err := db.QueryContext(skaidb.WithStreaming(ctx), "SELECT ...")
//
// Arguments bind the statement's "?" placeholders exactly as they do on a
// buffered query — typed, arrays and documents included — and travel in the
// streamed request itself (OP_QUERY_STREAM_PARAMS, server >= 0.330), so a
// bounded export needs no values written into its SQL:
//
//	rows, err := db.QueryContext(skaidb.WithStreaming(ctx),
//		"SELECT id, ts, body FROM events WHERE ts >= ? AND ts < ?", from, to)
//
// Without arguments the request is the original streaming opcode, which
// every server knows. A server too old for the request a call needs (the
// streaming opcode itself, or the parameterised form before 0.330) answers a
// buffered result instead: the call still works, it is just not streamed.
//
// The rows own the connection until they are closed: another statement on the
// same *sql.Conn fails with a "busy streaming" error until then.
//
// ALWAYS `defer rows.Close()`. database/sql closes a Rows for you when the
// iteration runs to the end or the context is cancelled — but NOT on a bare
// `break` out of the loop, and there is no finalizer, so a dropped Rows is
// never closed at all. Close is where an unfinished stream is made safe: the
// rest of it is drained when that is cheap, the connection is retired when it
// is not, and the pool never hands a half-read stream to the next caller.
// Skip the defer and break early, and the connection stays checked out,
// streaming, until the process ends.
func WithStreaming(ctx context.Context) context.Context {
	return context.WithValue(ctx, streamKey{}, true)
}

// Subscribe delivers a stream's events to fn as they arrive, blocking until
// ctx is cancelled or fn returns an error.
//
// A dependency-free helper over the stream's log: it pages the log with the
// keyset cursor and calls fn per event. The id is the position — keep the
// last one and pass it as `after` to resume exactly where you stopped,
// across restarts. Composites (k, doc) arrive as JSON text, like any other
// document column in this driver.
//
// This polls; for push delivery subscribe to $stream/<db>/<name> with any
// MQTT client instead. The events are identical.
//
//	err := skaidb.Subscribe(ctx, db, "big_orders", "", func(ev skaidb.Event) error {
//		return handle(ev)
//	})
func Subscribe(ctx context.Context, db *sql.DB, stream, after string, fn func(Event) error) error {
	log := "_stream_" + stream
	cur := after
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var (
			rows *sql.Rows
			err  error
		)
		if cur == "" {
			rows, err = db.QueryContext(ctx,
				"SELECT id, op, k, ts, doc FROM "+log+" ORDER BY id LIMIT 500")
		} else {
			rows, err = db.QueryContext(ctx,
				"SELECT id, op, k, ts, doc FROM "+log+" WHERE id > ? ORDER BY id LIMIT 500", cur)
		}
		if err != nil {
			return err
		}
		n := 0
		for rows.Next() {
			var ev Event
			if err := rows.Scan(&ev.ID, &ev.Op, &ev.Key, &ev.Ts, &ev.Doc); err != nil {
				rows.Close()
				return err
			}
			cur = ev.ID
			n++
			if err := fn(ev); err != nil {
				rows.Close()
				return err
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		if n == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(500 * time.Millisecond):
			}
		}
	}
}

// Event is one change captured by a stream.
type Event struct {
	// ID is the log position: keep the last one to resume.
	ID  string
	Op  string // "put" (matches now), "exit" (matched before, no longer does) or "delete"
	Key string // the row's primary key (JSON when composite)
	Ts  time.Time
	Doc string // the row document, as JSON text
}

// consistencyKey carries a per-statement consistency override on the context.
type consistencyKey struct{}

// WithConsistency overrides the connection's consistency for the statements
// run with this context — the per-statement control database/sql has no
// first-class shape for. Accepts "one", "quorum" or "all" (any case).
//
//	rows, err := db.QueryContext(skaidb.WithConsistency(ctx, "one"), "SELECT ...")
//
// An unrecognised level makes the statement fail rather than silently
// running at the connection default: a read that quietly used the wrong
// level is worse than one that errors.
func WithConsistency(ctx context.Context, level string) context.Context {
	return context.WithValue(ctx, consistencyKey{}, level)
}

// SetSearchWait turns the session's search wait on or off on a connection
// the caller has pinned with db.Conn. With on, the connection's INSERT,
// UPDATE and DELETE outside a transaction answer only once their rows are
// searchable — committed to the full-text search indexes on the members
// holding them, within the statement timeout — so a search that follows
// the write sees it. It executes SET SEARCH WAIT ON, or SET SEARCH WAIT
// DEFAULT for off, and is the same setting as that statement sent by hand.
//
//	conn, _ := db.Conn(ctx)
//	defer conn.Close()
//	if err := skaidb.SetSearchWait(ctx, conn, true); err != nil { ... }
//	_, err = conn.ExecContext(ctx, "INSERT INTO notes ...")
//	rows, err := conn.QueryContext(ctx, "SELECT id FROM notes WHERE MATCH(body, '...')")
//
// Like any session setting it holds for as long as the *sql.Conn is kept,
// and is cleared (SET SEARCH WAIT DEFAULT) before the connection's next
// borrower gets it. A write whose wait fell short fails with the server's
// "search wait not met" error: the write is applied, only not yet
// searchable everywhere.
func SetSearchWait(ctx context.Context, c *sql.Conn, on bool) error {
	statement := "SET SEARCH WAIT DEFAULT"
	if on {
		statement = "SET SEARCH WAIT ON"
	}
	_, err := c.ExecContext(ctx, statement)
	return err
}

// consistencyFor resolves the level for one statement: the context override
// if present, otherwise the connection's own.
func (c *conn) consistencyFor(ctx context.Context) (byte, error) {
	if ctx == nil {
		return c.consistency, nil
	}
	v, ok := ctx.Value(consistencyKey{}).(string)
	if !ok {
		return c.consistency, nil
	}
	switch strings.ToLower(v) {
	case "one":
		return consistencyOne, nil
	case "quorum":
		return consistencyQuorum, nil
	case "all":
		return consistencyAll, nil
	default:
		return 0, fmt.Errorf("skaidb: bad consistency %q", v)
	}
}

// applyContext wires ctx into this connection for one statement. A deadline
// becomes a socket deadline; cancellation forces any blocked read/write to
// return at once by setting a deadline in the past.
//
// An interrupted statement leaves the stream mid-frame, so the connection
// cannot safely be reused: it is marked broken and database/sql discards it
// (IsValid). The returned finish func stops the watcher, clears the deadline,
// and reports ctx.Err() in place of the resulting i/o timeout, so callers can
// test errors.Is(err, context.DeadlineExceeded) / context.Canceled as they
// would with any other driver.
//
// finish returns only once the watcher goroutine is gone. The connection
// goes back to database/sql when the statement returns — to the pool, or to
// the next statement on a pinned *sql.Conn — and a watcher that outlived the
// statement would act on it there: a context cancelled after the statement
// (`defer cancel()`) would break a healthy connection under its next user.
func (c *conn) applyContext(ctx context.Context) func(error) error {
	if ctx == nil {
		return func(err error) error { return err }
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = c.nc.SetDeadline(dl)
	}
	if ctx.Done() == nil { // context.Background(): nothing can cancel it
		return func(err error) error {
			_ = c.nc.SetDeadline(time.Time{})
			return err
		}
	}
	done := make(chan struct{})   // closed by finish: the statement is over
	exited := make(chan struct{}) // closed by the watcher on its way out
	fired := false                // the watcher's; finish reads it once exited is closed
	go func() {
		defer close(exited)
		select {
		case <-ctx.Done():
			select {
			case <-done:
				// Both were ready and the context was drawn: the statement
				// had finished, the connection is at a frame boundary and
				// there is nothing to interrupt.
				return
			default:
			}
			fired = true
			if errors.Is(ctx.Err(), context.Canceled) {
				c.cancelled.Store(true)
			}
			c.broken.Store(true)
			_ = c.nc.SetDeadline(time.Now())
		case <-done:
		}
	}()
	var once sync.Once
	return func(err error) error {
		once.Do(func() {
			close(done)
			<-exited
			if fired {
				c.retire()
				return
			}
			_ = c.nc.SetDeadline(time.Time{})
		})
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		// The socket deadline above and the context's own timer are two
		// independent clocks set to the same instant, and the read observes
		// its one first often enough to matter: `ctx.Err()` is still nil
		// while the connection has already failed with a timeout. Reporting
		// the raw i/o error there breaks the promise this function exists to
		// keep — `errors.Is(err, context.DeadlineExceeded)` came back false
		// on roughly one deadline in twenty. If the deadline has passed and
		// the error is the timeout it caused, name it for what it is.
		if dl, ok := ctx.Deadline(); ok && !time.Now().Before(dl) {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				return context.DeadlineExceeded
			}
		}
		return err
	}
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	rs, err := retryStop(ctx, c, func() (driver.Rows, error) { return c.queryContext(ctx, query, args) })
	if r, ok := rs.(*rows); ok && err == nil {
		// database/sql closes every result set it is handed, once.
		r.owner = c
		c.results.Add(1)
	}
	return rs, err
}

func (c *conn) queryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	lvl, err := c.consistencyFor(ctx)
	if err != nil {
		return nil, err
	}
	c.stmtLevel = lvl
	defer func() { c.stmtLevel = c.consistency }()
	finish := c.applyContext(ctx)
	if ctx != nil && ctx.Value(streamKey{}) != nil {
		rs, err := c.streamQuery(query, args)
		if err == nil {
			// A stream stays open while the caller iterates, so the deadline
			// and the cancel watcher must outlive this call — Close ends them.
			if r, ok := rs.(*rows); ok {
				r.release = finish
			}
			return rs, nil
		}
		if !errors.Is(err, errNoStreaming) && !errors.Is(err, errNoParamStreaming) &&
			!errors.Is(err, errUnpreparable) {
			return nil, finish(err)
		}
		// Nothing ran: the server could not decode the request, or could
		// not bind the arguments into this statement kind. Fall through to
		// the buffered path, which runs the call as if it were not streamed.
	}
	if len(args) > 0 {
		r, err := c.preparedRoundtrip(query, args)
		if err == nil {
			rs, err := c.readRows(r)
			if err != nil {
				return nil, finish(err)
			}
			return rs, finish(nil)
		}
		if !errors.Is(err, errUnpreparable) {
			return nil, finish(err)
		}
	}
	sqlText, err := bind(query, args)
	if err != nil {
		return nil, finish(err)
	}
	rs, err := c.query(sqlText)
	if err != nil {
		return nil, finish(err)
	}
	return rs, finish(nil)
}

// preparedRoundtrip prepares (or reuses) the statement and executes it with
// typed parameters. Returns errUnpreparable for statement kinds the server
// declines, so the caller can fall back to client-side text binding.
func (c *conn) preparedRoundtrip(query string, args []driver.NamedValue) (*reader, error) {
	id, nparams, cached, err := c.prepareServer(query)
	if err != nil {
		return nil, err
	}
	if !cached {
		// Past the cache's capacity the id is used once: free its server
		// slot after the reply (sendPrepared has read it by then), or a
		// long-lived connection runs into the server's per-connection cap.
		defer c.closePrepared(id)
	}
	if nparams != len(args) {
		return nil, fmt.Errorf("skaidb: statement expects %d parameters, got %d", nparams, len(args))
	}
	return c.sendPrepared(id, args)
}

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return retryStop(ctx, c, func() (driver.Result, error) { return c.execContext(ctx, query, args) })
}

func (c *conn) execContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	lvl, err := c.consistencyFor(ctx)
	if err != nil {
		return nil, err
	}
	c.stmtLevel = lvl
	defer func() { c.stmtLevel = c.consistency }()
	finish := c.applyContext(ctx)
	if len(args) > 0 {
		r, err := c.preparedRoundtrip(query, args)
		if err == nil {
			res, err := c.readResult(r)
			if err != nil {
				return nil, finish(err)
			}
			return res, finish(nil)
		}
		if !errors.Is(err, errUnpreparable) {
			return nil, finish(err)
		}
	}
	sqlText, err := bind(query, args)
	if err != nil {
		return nil, finish(err)
	}
	res, err := c.exec(sqlText)
	if err != nil {
		return nil, finish(err)
	}
	return res, finish(nil)
}

// encodeValue writes v as a TYPED skaidb value (tag + payload) — the inverse
// of decodeValue. This is what server-side prepared binding buys: arrays and
// documents have no SQL literal form, so they can only travel as typed
// values, never as interpolated text.
func encodeValue(out []byte, v any) ([]byte, error) {
	switch x := v.(type) {
	case nil:
		return append(out, 0), nil
	case bool:
		b := byte(0)
		if x {
			b = 1
		}
		return append(out, 1, b), nil
	case int:
		return binary.LittleEndian.AppendUint64(append(out, 2), uint64(int64(x))), nil
	case int32:
		return binary.LittleEndian.AppendUint64(append(out, 2), uint64(int64(x))), nil
	case int64:
		return binary.LittleEndian.AppendUint64(append(out, 2), uint64(x)), nil
	case float32:
		return encodeValue(out, float64(x))
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, fmt.Errorf("skaidb: cannot bind NaN/Infinity")
		}
		return binary.LittleEndian.AppendUint64(append(out, 3), math.Float64bits(x)), nil
	case string:
		out = binary.LittleEndian.AppendUint32(append(out, 5), uint32(len(x)))
		return append(out, x...), nil
	case []byte:
		out = binary.LittleEndian.AppendUint32(append(out, 6), uint32(len(x)))
		return append(out, x...), nil
	case time.Time:
		return binary.LittleEndian.AppendUint64(append(out, 8), uint64(x.UnixMilli())), nil
	case []any:
		out = binary.LittleEndian.AppendUint32(append(out, 9), uint32(len(x)))
		var err error
		for _, item := range x {
			if out, err = encodeValue(out, item); err != nil {
				return nil, err
			}
		}
		return out, nil
	case map[string]any:
		out = binary.LittleEndian.AppendUint32(append(out, 10), uint32(len(x)))
		// Sorted so the same map always produces the same bytes.
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var err error
		for _, k := range keys {
			out = binary.LittleEndian.AppendUint32(out, uint32(len(k)))
			out = append(out, k...)
			if out, err = encodeValue(out, x[k]); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	// Composite elements do not pass through database/sql's converter, so
	// the normalisation it does for top-level scalars is repeated here:
	// Valuers, pointers, and every integer/float/bool/string kind (named
	// types included) reduce to the cases above.
	if vr, ok := v.(driver.Valuer); ok {
		dv, err := vr.Value()
		if err != nil {
			return nil, err
		}
		return encodeValue(out, dv)
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Bool:
		return encodeValue(out, rv.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return encodeValue(out, rv.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		if rv.Uint() > math.MaxInt64 {
			return nil, fmt.Errorf("skaidb: cannot bind %d: exceeds the Int range", rv.Uint())
		}
		return encodeValue(out, int64(rv.Uint()))
	case reflect.Float32, reflect.Float64:
		return encodeValue(out, rv.Float())
	case reflect.String:
		return encodeValue(out, rv.String())
	case reflect.Pointer:
		if rv.IsNil() {
			return append(out, 0), nil
		}
		return encodeValue(out, rv.Elem().Interface())
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8 {
			return encodeValue(out, rv.Bytes()) // a named byte slice (json.RawMessage) is Bytes
		}
		items := make([]any, rv.Len())
		for i := range items {
			items[i] = rv.Index(i).Interface()
		}
		return encodeValue(out, items)
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return nil, fmt.Errorf("skaidb: document keys must be strings")
		}
		m := make(map[string]any, rv.Len())
		iter := rv.MapRange()
		for iter.Next() {
			m[iter.Key().String()] = iter.Value().Interface()
		}
		return encodeValue(out, m)
	}
	return nil, fmt.Errorf("skaidb: cannot bind value of type %T", v)
}

// errUnpreparable marks a statement kind the server declines to prepare (DDL,
// session statements). The caller then falls back to client-side text binding.
var errUnpreparable = fmt.Errorf("skaidb: statement cannot be prepared")

// preparedCacheSize bounds the per-connection statement cache, below the
// server's cap of 256 open statements per connection.
const preparedCacheSize = 240

// prepareServer prepares sqlText on the SERVER, returning (id, paramCount,
// cached). Cached per connection: a prepared id is only meaningful on the
// connection that created it. When the cache is full the statement is
// prepared but not kept (cached=false), and the caller closes it after use.
func (c *conn) prepareServer(sqlText string) (uint32, int, bool, error) {
	if hit, ok := c.prepared[sqlText]; ok {
		return hit.id, hit.nparams, true, nil
	}
	if c.closed {
		return 0, 0, false, fmt.Errorf("skaidb: connection closed")
	}
	if c.streaming.Load() {
		return 0, 0, false, errStreamBusy
	}
	body := []byte(sqlText)
	req := append([]byte{2}, make([]byte, 0, 4+len(body))...)
	req = binary.LittleEndian.AppendUint32(req, uint32(len(body)))
	req = append(req, body...)
	frame, _, err := c.roundTrip(req)
	if err != nil {
		// Nothing ran: a PREPARE executes nothing, so wherever its round
		// trip failed the statement is safe to run on another connection —
		// driver.ErrBadConn, even when the request was written.
		return 0, 0, false, c.transportErr(err, false)
	}
	r := &reader{buf: frame}
	switch r.u8() {
	case 4: // Prepared
		id := r.u32()
		n := int(r.u16())
		if r.err != nil {
			return 0, 0, false, r.err
		}
		if len(c.prepared) < preparedCacheSize {
			c.prepared[sqlText] = preparedStmt{id: id, nparams: n}
			return id, n, true, nil
		}
		return id, n, false, nil
	case 3: // Error
		msg := r.text()
		if msg == string(stop) || strings.HasPrefix(msg, preparedTableFull) {
			// Shutdown and capacity refusals must reach the caller.
			// Neither permits fallback to a text query.
			return 0, 0, false, serverError(msg)
		}
		return 0, 0, false, fmt.Errorf("%w: %s", errUnpreparable, msg)
	}
	// Not an answer to a prepare. Whatever it is, the connection is out of
	// step with the server: what follows on the socket would be read as the
	// next statement's answer.
	c.retire()
	return 0, 0, false, fmt.Errorf("skaidb: unexpected prepare response")
}

// preparedTableFull starts the server's refusal of a prepare on a connection
// that already holds as many statements as the server keeps for one (256):
// "too many prepared statements (max 256); close some first". The cache
// above stays below that and closes what it does not keep, so the refusal
// means the statements were prepared past it.
const preparedTableFull = "too many prepared statements"

// closePrepared frees a prepared statement's server slot (OP_CLOSE),
// best-effort: a failure only means the slot dies with the connection. A
// transport failure leaves the socket out of step, so it retires the
// connection.
func (c *conn) closePrepared(id uint32) {
	if c.closed || c.broken.Load() || c.streaming.Load() {
		return
	}
	req := binary.LittleEndian.AppendUint32([]byte{4}, id)
	if _, _, err := c.roundTrip(req); err != nil {
		c.retire()
	}
}

// sendPrepared executes a prepared statement with TYPED parameters.
func (c *conn) sendPrepared(id uint32, args []driver.NamedValue) (*reader, error) {
	if c.closed {
		return nil, fmt.Errorf("skaidb: connection closed")
	}
	if c.streaming.Load() {
		return nil, errStreamBusy
	}
	req := []byte{3, c.stmtLevel}
	req = binary.LittleEndian.AppendUint32(req, id)
	req, err := appendParams(req, args)
	if err != nil {
		return nil, err
	}
	frame, sent, err := c.roundTrip(req)
	if err != nil {
		return nil, c.transportErr(err, sent)
	}
	return &reader{buf: frame}, nil
}

// appendParams appends the typed parameter vector OP_EXECUTE and
// OP_QUERY_STREAM_PARAMS share: u16 count, then each value's §4 encoding
// behind its u32 length, in "?" order.
func appendParams(req []byte, args []driver.NamedValue) ([]byte, error) {
	if len(args) > math.MaxUint16 {
		return nil, fmt.Errorf("skaidb: %d parameters, over the protocol's %d", len(args), math.MaxUint16)
	}
	req = binary.LittleEndian.AppendUint16(req, uint16(len(args)))
	for _, a := range args {
		vb, err := encodeValue(nil, a.Value)
		if err != nil {
			return nil, err
		}
		req = binary.LittleEndian.AppendUint32(req, uint32(len(vb)))
		req = append(req, vb...)
	}
	return req, nil
}

func (c *conn) sendQuery(sqlText string) (*reader, error) {
	if c.closed {
		return nil, fmt.Errorf("skaidb: connection closed")
	}
	if c.streaming.Load() {
		return nil, errStreamBusy
	}
	body := []byte(sqlText)
	req := make([]byte, 0, 6+len(body))
	req = append(req, 1, c.stmtLevel)
	req = binary.LittleEndian.AppendUint32(req, uint32(len(body)))
	req = append(req, body...)
	frame, sent, err := c.roundTrip(req)
	if err != nil {
		return nil, c.transportErr(err, sent)
	}
	return &reader{buf: frame}, nil
}

func (c *conn) query(sqlText string) (driver.Rows, error) {
	kind, database := sessionStatement(sqlText)
	r, err := c.sendSession(kind, sqlText)
	if err != nil {
		return nil, err
	}
	if r == nil { // answered here: endLost
		return &rows{cols: []string{}}, nil
	}
	rs, err := c.readRows(r)
	c.note(kind, database, sqlText, err == nil)
	return rs, err
}

// sendSession is sendQuery for a statement of the given kind: the COMMIT or
// ROLLBACK of a transaction whose connection is gone is answered here
// instead of sent (endLost) — with an error, or with a nil reader for
// success.
func (c *conn) sendSession(kind sessionKind, sqlText string) (*reader, error) {
	if c.broken.Load() {
		if answered, err := c.endLost(kind, nil); answered {
			return nil, err
		}
	}
	r, err := c.sendQuery(sqlText)
	if err != nil {
		_, err = c.endLost(kind, err)
		return nil, err
	}
	return r, nil
}

// readRowsBody parses a Rows frame whose tag has already been consumed.
func (c *conn) readRowsBody(r *reader) (driver.Rows, error) {
	ncols := int(r.u32())
	cols := make([]string, ncols)
	for i := range cols {
		cols[i] = r.text()
	}
	nrows := int(r.u32())
	data := make([][]driver.Value, nrows)
	for i := 0; i < nrows; i++ {
		ncells := int(r.u32())
		row := make([]driver.Value, ncells)
		for j := 0; j < ncells; j++ {
			row[j] = r.cell()
		}
		data[i] = row
	}
	if r.err != nil {
		return nil, r.err
	}
	return &rows{cols: cols, data: data}, nil
}

func (c *conn) readRows(r *reader) (driver.Rows, error) {
	switch tag := r.u8(); tag {
	case 0: // Rows
		ncols := int(r.u32())
		cols := make([]string, ncols)
		for i := range cols {
			cols[i] = r.text()
		}
		nrows := int(r.u32())
		data := make([][]driver.Value, nrows)
		for i := 0; i < nrows; i++ {
			ncells := int(r.u32())
			row := make([]driver.Value, ncells)
			for j := 0; j < ncells; j++ {
				row[j] = r.cell()
			}
			data[i] = row
		}
		if r.err != nil {
			return nil, r.err
		}
		return &rows{cols: cols, data: data}, nil
	case 8: // ResultSets: a CALL whose body EMITted — first set current
		n := int(r.u32())
		sets := make([]resultSet, 0, n)
		for s := 0; s < n; s++ {
			ncols := int(r.u32())
			cols := make([]string, ncols)
			for i := range cols {
				cols[i] = r.text()
			}
			nrows := int(r.u32())
			data := make([][]driver.Value, nrows)
			for i := 0; i < nrows; i++ {
				ncells := int(r.u32())
				row := make([]driver.Value, ncells)
				for j := 0; j < ncells; j++ {
					row[j] = r.cell()
				}
				data[i] = row
			}
			sets = append(sets, resultSet{cols: cols, data: data})
		}
		if r.err != nil {
			return nil, r.err
		}
		if len(sets) == 0 {
			return &rows{cols: []string{}, data: nil}, nil
		}
		return &rows{cols: sets[0].cols, data: sets[0].data, more: sets[1:]}, nil
	case 1: // Mutation: a SELECT-less result; surface an empty row set
		return &rows{cols: []string{}, data: nil}, nil
	case 2: // Ddl
		return &rows{cols: []string{}, data: nil}, nil
	case 3:
		return nil, serverError(r.text())
	default:
		c.retire() // see unknownTag
		return nil, unknownTag(tag)
	}
}

// unknownTag is the error for an answer whose first byte is no response tag
// the statement can have. The connection it came on is retired: the driver
// cannot tell where that answer ends, so whatever is behind it on the socket
// would be read as the answer to the next statement.
func unknownTag(tag byte) error {
	return fmt.Errorf("skaidb: unknown response tag %d", tag)
}

func (c *conn) exec(sqlText string) (driver.Result, error) {
	kind, database := sessionStatement(sqlText)
	r, err := c.sendSession(kind, sqlText)
	if err != nil {
		return nil, err
	}
	if r == nil { // answered here: endLost
		return result{}, nil
	}
	res, err := c.readResult(r)
	c.note(kind, database, sqlText, err == nil)
	return res, err
}

func (c *conn) readResult(r *reader) (driver.Result, error) {
	switch tag := r.u8(); tag {
	case 0: // Rows returned to Exec — discard, report 0 affected
		return result{affected: 0}, nil
	case 1:
		return result{affected: int64(r.u64())}, nil
	case 2:
		return result{affected: 0}, nil
	case 3:
		return nil, serverError(r.text())
	default:
		c.retire() // see unknownTag
		return nil, unknownTag(tag)
	}
}

// ---- stmt / rows / result --------------------------------------------------

type stmt struct {
	c     *conn
	query string
	n     int
}

func (s *stmt) Close() error  { return nil }
func (s *stmt) NumInput() int { return s.n }

// QueryContext / ExecContext (driver.StmtQueryContext / StmtExecContext) are
// what database/sql calls for a *sql.Stmt. They take the same path as a
// direct db.Query/db.Exec with arguments: the statement is prepared on the
// server (once per pooled connection, by text) and run with TYPED
// parameters, so arrays and documents bind through a *sql.Stmt exactly as
// they do through db.Exec — and the context's deadline, cancellation and
// WithConsistency override apply.
func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.c.QueryContext(ctx, s.query, args)
}
func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.c.ExecContext(ctx, s.query, args)
}

// Query / Exec are the legacy driver.Stmt entry points; database/sql only
// reaches them when the Context variants above are missing, so in practice
// they are never called. Kept for the interface, on the client-side text path.
func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	sqlText, err := bind(s.query, named(args))
	if err != nil {
		return nil, err
	}
	return s.c.query(sqlText)
}
func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	sqlText, err := bind(s.query, named(args))
	if err != nil {
		return nil, err
	}
	return s.c.exec(sqlText)
}

type rows struct {
	cols []string
	data [][]driver.Value
	pos  int
	// Further result sets of a multi-set reply (a CALL whose body EMITs),
	// served through database/sql's NextResultSet.
	more []resultSet
	// Streaming state (nil c = fully materialised, the classic path).
	c    *conn
	done bool
	// Ends the statement's context watcher/deadline; set only on the
	// streaming path, where the statement outlives QueryContext.
	release func(error) error
	// The connection that counts this result set as open (conn.results)
	// until Close; nil for one database/sql never saw.
	owner *conn
}

// streamQuery issues OP_QUERY_STREAM and returns rows that pull chunks from
// the wire as database/sql asks for them, so the client holds one chunk
// rather than the whole result. database/sql's Rows.Next is already
// pull-based, so this is a better fit than materialising and walking a
// slice — which is what the non-streaming path does.
//
// With arguments — and only then — the request is OP_QUERY_STREAM_PARAMS
// instead: the same SQL, then the typed parameter vector OP_EXECUTE carries.
// A parameterless stream stays the original request, which every server
// knows.
//
// A statement that is not row-producing is answered with one ordinary frame.
// The errors QueryContext answers with the buffered path instead are
// errNoStreaming and errNoParamStreaming (a server without the opcode) and
// errUnpreparable (a statement kind the server binds only as text).
func (c *conn) streamQuery(sqlText string, args []driver.NamedValue) (driver.Rows, error) {
	if c.closed {
		return nil, fmt.Errorf("skaidb: connection closed")
	}
	if c.streaming.Load() {
		return nil, errStreamBusy
	}
	body := []byte(sqlText)
	req := make([]byte, 0, 6+len(body))
	if len(args) == 0 {
		req = append(req, 5, c.stmtLevel) // OP_QUERY_STREAM
	} else {
		req = append(req, 9, c.stmtLevel) // OP_QUERY_STREAM_PARAMS
	}
	req = binary.LittleEndian.AppendUint32(req, uint32(len(body)))
	req = append(req, body...)
	if len(args) > 0 {
		var err error
		if req, err = appendParams(req, args); err != nil {
			return nil, err
		}
	}
	frame, sent, err := c.roundTrip(req)
	if err != nil {
		return nil, c.transportErr(err, sent)
	}
	r := &reader{buf: frame}
	switch r.u8() {
	case 5: // RowsHeader — a real stream follows
		ncols := int(r.u32())
		cols := make([]string, ncols)
		for i := range cols {
			cols[i] = r.text()
		}
		if r.err != nil {
			// A truncated header leaves the chunks behind it unread and no
			// way to tell where the next frame starts.
			c.retire()
			return nil, r.err
		}
		// Busy until RowsEnd or Error; rows.Close hands the socket back.
		c.streaming.Store(true)
		return &rows{cols: cols, c: c}, nil
	case 0: // Rows — server chose to answer in one frame
		return c.readRowsBody(r)
	case 8: // ResultSets — a CALL whose body EMITted, in one frame
		return c.readRows(&reader{buf: frame})
	case 1, 2: // Mutation / Ddl through a streaming call
		if len(args) == 0 {
			kind, database := sessionStatement(sqlText)
			c.note(kind, database, sqlText, true)
		}
		return &rows{cols: []string{}, done: true}, nil
	case 3:
		msg := r.text()
		if strings.Contains(msg, "unknown opcode") {
			if len(args) > 0 {
				return nil, fmt.Errorf("%w: %s", errNoParamStreaming, msg)
			}
			return nil, errNoStreaming
		}
		// Matched whole, never as a substring: it is the server's answer
		// when binding fails, before anything runs, and a fallback after an
		// error raised once execution had started would run the statement
		// a second time.
		if len(args) > 0 && msg == unbindableKind {
			return nil, fmt.Errorf("%w: %s", errUnpreparable, msg)
		}
		if len(args) == 0 {
			kind, database := sessionStatement(sqlText)
			c.note(kind, database, sqlText, false)
		}
		return nil, serverError(msg)
	}
	c.retire() // not an answer to this request: see unknownTag
	return nil, fmt.Errorf("skaidb: unexpected response to stream request")
}

// errNoStreaming marks a server too old to know OP_QUERY_STREAM.
var errNoStreaming = fmt.Errorf("skaidb: server does not support streaming")

// errNoParamStreaming marks a server too old to know OP_QUERY_STREAM_PARAMS
// (before 0.330): it still streams a parameterless statement, but cannot
// carry arguments with one.
var errNoParamStreaming = errors.New("skaidb: server does not support parameterised streaming (skaidb >= 0.330)")

// unbindableKind is the server's whole answer to arguments sent with a
// statement kind it does not bind (DDL, session statements): those take the
// client-side text path, as they do when prepared.
const unbindableKind = "statement kind cannot be prepared"

// errStreamBusy rejects a statement issued while a streamed result set is
// still in flight on the same connection. Replies come back in request order,
// so a second request here would be answered with the stream's next chunk
// while the stream's RowsEnd went to the second caller's decoder — two
// silently wrong answers. Failing the newcomer is the only outcome that
// reports the mistake to whoever made it.
var errStreamBusy = errors.New("skaidb: connection is busy streaming a result set — close those rows before running another statement")

// Bounds on the drain of an abandoned stream (rows.abandon). Swallowing the
// tail of a page or two is cheap and keeps a pooled connection alive; the
// tail of a million-row scan is neither, and the caller has already said it
// does not want those rows.
const (
	drainMaxFrames = 64
	drainMaxBytes  = 8 << 20
)

// drainTimeout caps how long Close waits on a peer that has gone quiet
// mid-stream. A var so the tests can shorten it.
var drainTimeout = 2 * time.Second

// fill pulls the next chunk. io.EOF once RowsEnd arrives.
func (r *rows) fill() error {
	for {
		frame, err := r.c.readFrame()
		if err != nil {
			r.endStream()
			r.c.observeFailure()
			return r.c.transportErr(err, true)
		}
		rd := &reader{buf: frame}
		switch rd.u8() {
		case 6: // RowsChunk
			n := int(rd.u32())
			if n == 0 {
				continue // empty chunk: keep reading
			}
			data := make([][]driver.Value, n)
			for i := 0; i < n; i++ {
				ncells := int(rd.u32())
				row := make([]driver.Value, ncells)
				for j := 0; j < ncells; j++ {
					row[j] = rd.cell()
				}
				data[i] = row
			}
			if rd.err != nil {
				// Half a chunk decoded: the frame boundary is still good, but
				// the rest of the stream is not ours to interpret any more.
				r.endStream()
				r.c.retire()
				return rd.err
			}
			r.data, r.pos = data, 0
			return nil
		case 7: // RowsEnd
			r.endStream()
			return io.EOF
		case 3:
			// An Error ends the stream: the rows already delivered stay
			// valid, and the socket is back at a frame boundary.
			r.endStream()
			return serverError(rd.text())
		default:
			r.endStream()
			r.c.retire()
			return fmt.Errorf("skaidb: unexpected frame in stream")
		}
	}
}

// One decoded result set of a multi-set reply.
type resultSet struct {
	cols []string
	data [][]driver.Value
}

// HasNextResultSet reports whether a further result set follows
// (driver.RowsNextResultSet).
func (r *rows) HasNextResultSet() bool { return len(r.more) > 0 }

// NextResultSet advances to the next result set of a multi-set reply.
func (r *rows) NextResultSet() error {
	if len(r.more) == 0 {
		return io.EOF
	}
	next := r.more[0]
	r.more = r.more[1:]
	r.cols, r.data, r.pos = next.cols, next.data, 0
	return nil
}

func (r *rows) Columns() []string { return r.cols }

// endStream marks the exchange over and frees the connection for the next
// statement. Every path that reaches a frame boundary calls it, and so does
// Close — which database/sql runs on exhaustion and on a cancelled context,
// but not on a bare `break`.
func (r *rows) endStream() {
	r.done = true
	if r.c != nil {
		r.c.streaming.Store(false)
	}
}

// abandon puts the socket back on a request boundary after the caller walked
// away from a stream mid-flight — an early break, a Scan error, a cancelled
// context. The unread RowsChunk/RowsEnd frames are still queued, and
// database/sql hands the connection straight to the next caller, who would
// decode a leftover chunk as the answer to its own statement (surfacing, if
// it is lucky enough to fail at all, as "unknown response tag 6").
//
// PROTOCOL.md §3.4 allows either remedy: drain the rest, or stop using the
// connection. This drains within drainMaxFrames/drainMaxBytes/drainTimeout
// and otherwise retires the connection, which fails IsValid — the pool health
// check database/sql runs before reuse — so the socket is closed rather than
// handed to the next caller. driver.ErrBadConn is not the tool here: it asks
// database/sql to RETRY a statement elsewhere, and there is nothing to retry.
//
// Both outcomes are correct and neither is the caller's fault, so neither is
// reported as an error.
func (r *rows) abandon() {
	if r.c.closed || r.c.broken.Load() {
		return // nothing to drain from a socket already on its way out
	}
	// A peer that stops talking mid-stream must not block Close forever.
	_ = r.c.nc.SetReadDeadline(time.Now().Add(drainTimeout))
	defer func() { _ = r.c.nc.SetReadDeadline(time.Time{}) }()
	budget := drainMaxBytes
	for i := 0; i < drainMaxFrames; i++ {
		frame, err := r.c.readFrame()
		if err != nil {
			r.c.retire()
			return
		}
		budget -= len(frame)
		switch (&reader{buf: frame}).u8() {
		case 7, 3: // RowsEnd, or an Error ending the stream early
			return
		case 6: // RowsChunk: discarded unparsed, only its size matters here
			if budget < 0 {
				r.c.retire()
				return
			}
		default:
			// Not a stream frame at all, so the connection was already out of
			// step; there is nothing to resynchronise to.
			r.c.retire()
			return
		}
	}
	r.c.retire()
}

// Close ends the result set, and is the hook where an abandoned stream is made
// safe (see abandon).
//
// database/sql calls it when the iteration is exhausted and when the context
// is cancelled — but NOT on a bare `break`, and never from a finalizer. So
// this runs on an abandoned stream only because the caller wrote
// `defer rows.Close()`, which is why the package doc insists on it.
func (r *rows) Close() error {
	if r.c != nil && !r.done {
		r.abandon()
	}
	r.endStream()
	if r.release != nil {
		r.release(nil)
		r.release = nil
	}
	if r.owner != nil {
		r.owner.results.Add(-1)
		r.owner = nil
	}
	return nil
}
func (r *rows) Next(dest []driver.Value) error {
	if r.pos >= len(r.data) {
		if r.c == nil || r.done {
			return io.EOF
		}
		if err := r.fill(); err != nil {
			return err
		}
	}
	copy(dest, r.data[r.pos])
	r.pos++
	return nil
}

type result struct{ affected int64 }

// LastInsertId is not carried on the wire: a generated id comes back as a
// row — `db.QueryRow("INSERT INTO t (name) VALUES (?) RETURNING id", n).Scan(&id)`.
func (r result) LastInsertId() (int64, error) {
	return 0, fmt.Errorf("skaidb: no LastInsertId — use INSERT … RETURNING id with QueryRow")
}
func (r result) RowsAffected() (int64, error) { return r.affected, nil }

// ---- value decoding (§4) ---------------------------------------------------

// decodeValue returns a database/sql-compatible driver.Value. Composite values
// (Array, Document) are surfaced as a JSON string so they can be Scanned into a
// string or []byte.
func decodeValue(r *reader) driver.Value {
	v := decodeNative(r)
	switch v.(type) {
	case []interface{}, map[string]interface{}:
		return jsonString(v)
	default:
		return v
	}
}

// decodeNative decodes into a plain Go value, recursing into composites.
func decodeNative(r *reader) interface{} {
	switch tag := r.u8(); tag {
	case 0:
		return nil
	case 1:
		return r.u8() != 0
	case 2:
		return int64(r.u64())
	case 3:
		return math.Float64frombits(r.u64())
	case 4: // Decimal -> string
		mant := r.take(16)
		scale := r.u32()
		return decimalString(mant, scale)
	case 5:
		return r.text()
	case 6:
		return append([]byte(nil), r.blob()...)
	case 7: // Uuid -> canonical string
		b := r.take(16)
		return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
	case 8: // Timestamp(ms) -> time.Time
		return time.UnixMilli(int64(r.u64())).UTC()
	case 9: // Array
		n := int(r.u32())
		arr := make([]interface{}, n)
		for i := range arr {
			arr[i] = decodeNative(r)
		}
		return arr
	case 10: // Document (insertion order not preserved in a Go map)
		n := int(r.u32())
		m := make(map[string]interface{}, n)
		for i := 0; i < n; i++ {
			k := r.text()
			m[k] = decodeNative(r)
		}
		return m
	default:
		r.err = fmt.Errorf("skaidb: unknown value tag %d", tag)
		return nil
	}
}

type reader struct {
	buf []byte
	pos int
	err error
}

func (r *reader) take(n int) []byte {
	if r.err != nil {
		return make([]byte, n)
	}
	if r.pos+n > len(r.buf) {
		r.err = fmt.Errorf("skaidb: truncated server message")
		return make([]byte, n)
	}
	b := r.buf[r.pos : r.pos+n]
	r.pos += n
	return b
}
func (r *reader) u8() byte    { return r.take(1)[0] }
func (r *reader) u16() uint16 { return binary.LittleEndian.Uint16(r.take(2)) }
func (r *reader) u32() uint32 { return binary.LittleEndian.Uint32(r.take(4)) }
func (r *reader) u64() uint64 { return binary.LittleEndian.Uint64(r.take(8)) }
func (r *reader) blob() []byte {
	n := int(r.u32())
	return r.take(n)
}
func (r *reader) text() string { return string(r.blob()) }

// cell reads one cell of a row: a value behind its length. A value that
// cannot be decoded — a type tag the driver does not know, a value cut short
// — is the message's error, like a message cut short itself: it is not read
// as NULL, or as whatever the bytes that did arrive spell.
func (r *reader) cell() driver.Value {
	c := &reader{buf: r.blob()}
	v := decodeValue(c)
	if c.err != nil && r.err == nil {
		r.err = c.err
	}
	return v
}

// ---- parameter binding (§5) ------------------------------------------------

func named(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, a := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: a}
	}
	return out
}

func bind(query string, args []driver.NamedValue) (string, error) {
	if len(args) == 0 {
		return query, nil
	}
	var b strings.Builder
	inStr := false
	idx := 0
	for i := 0; i < len(query); i++ {
		ch := query[i]
		if inStr {
			b.WriteByte(ch)
			if ch == '\'' {
				if i+1 < len(query) && query[i+1] == '\'' {
					b.WriteByte('\'')
					i++
				} else {
					inStr = false
				}
			}
			continue
		}
		if ch == '\'' {
			inStr = true
			b.WriteByte(ch)
			continue
		}
		if ch == '?' {
			if idx >= len(args) {
				return "", fmt.Errorf("skaidb: more placeholders than parameters")
			}
			s, err := quote(args[idx].Value)
			if err != nil {
				return "", err
			}
			b.WriteString(s)
			idx++
			continue
		}
		b.WriteByte(ch)
	}
	if idx != len(args) {
		return "", fmt.Errorf("skaidb: more parameters than placeholders")
	}
	return b.String(), nil
}

func quote(v driver.Value) (string, error) {
	switch x := v.(type) {
	case nil:
		return "NULL", nil
	case bool:
		if x {
			return "TRUE", nil
		}
		return "FALSE", nil
	case int64:
		return strconv.FormatInt(x, 10), nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return "", fmt.Errorf("skaidb: cannot bind NaN/Infinity")
		}
		return strconv.FormatFloat(x, 'g', -1, 64), nil
	case string:
		return "'" + strings.ReplaceAll(x, "'", "''") + "'", nil
	case []byte:
		return "'" + hex.EncodeToString(x) + "'", nil
	case time.Time:
		return strconv.FormatInt(x.UnixMilli(), 10), nil
	default:
		return "", fmt.Errorf("skaidb: cannot bind value of type %T", v)
	}
}

func stripStrings(s string) string {
	var b strings.Builder
	inStr := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inStr {
			if ch == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
					continue
				}
				inStr = false
			}
			continue
		}
		if ch == '\'' {
			inStr = true
			continue
		}
		b.WriteByte(ch)
	}
	return b.String()
}

// ---- small crypto + helpers ------------------------------------------------

func hmacSHA256(key, msg []byte) []byte {
	m := hmac.New(sha256.New, key)
	m.Write(msg)
	return m.Sum(nil)
}

// pbkdf2SHA256 implements PBKDF2-HMAC-SHA256 (kept local to avoid x/crypto).
func pbkdf2SHA256(password, salt []byte, iter, keyLen int) []byte {
	hashLen := sha256.Size
	numBlocks := (keyLen + hashLen - 1) / hashLen
	var out []byte
	for block := 1; block <= numBlocks; block++ {
		var idx [4]byte
		binary.BigEndian.PutUint32(idx[:], uint32(block))
		u := hmacSHA256(password, append(append([]byte(nil), salt...), idx[:]...))
		t := append([]byte(nil), u...)
		for i := 1; i < iter; i++ {
			u = hmacSHA256(password, u)
			for j := range t {
				t[j] ^= u[j]
			}
		}
		out = append(out, t...)
	}
	return out[:keyLen]
}

func appendStr(b []byte, s string) []byte {
	b = binary.LittleEndian.AppendUint32(b, uint32(len(s)))
	return append(b, s...)
}

func mustFrame(b []byte, err error) []byte {
	if err != nil {
		return nil
	}
	return b
}

func decimalString(mant []byte, scale uint32) string {
	// little-endian signed 16-byte integer -> decimal string with scale
	v := bigIntFromLE(mant)
	s := v.String()
	if scale == 0 {
		return s
	}
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	for uint32(len(s)) <= scale {
		s = "0" + s
	}
	point := uint32(len(s)) - scale
	res := s[:point] + "." + s[point:]
	if neg {
		res = "-" + res
	}
	return res
}

// bigIntFromLE interprets b as a little-endian two's-complement integer.
func bigIntFromLE(b []byte) *big.Int {
	le := make([]byte, len(b))
	for i := range b {
		le[i] = b[len(b)-1-i] // reverse to big-endian
	}
	v := new(big.Int).SetBytes(le)
	if len(b) > 0 && b[len(b)-1]&0x80 != 0 { // negative
		v.Sub(v, new(big.Int).Lsh(big.NewInt(1), uint(8*len(b))))
	}
	return v
}

func jsonString(v interface{}) string {
	b, err := json.Marshal(v)
	if err != nil {
		return "null"
	}
	return string(b)
}
