package clickhouse

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/clickhousequery"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/cherr"
)

var (
	_ sqlconnect.ValidationReporter = (*DB)(nil)
	// versionFloor is the lowest supported server version. It never sits below
	// clickhouse-go's own minimum, 25.8.0.
	versionFloor = [3]int{26, 3, 0}
)

const (
	// maxConcurrentValidations bounds concurrent ValidateContext calls. Each
	// call holds its own connection plus three for the host comparison, so
	// 2 x 4 stays under the pool's ten.
	maxConcurrentValidations = 2
	// validationOpenTimeout bounds the first validation request: the dial,
	// the TLS handshake and the hello query.
	validationOpenTimeout = 90 * time.Second
	// validationBudget bounds the validation reads when the caller sets no
	// earlier deadline. It covers the open, the stage 3 reads, the probe and
	// the stage 5 reads.
	validationBudget = 3 * time.Minute
	// probeCleanupTimeout bounds the probe cleanup, which runs on a context
	// detached from the caller.
	probeCleanupTimeout = 60 * time.Second
	// probeSettlePolls and probeSettleInterval bound the wait for a probe
	// CREATE with an unknown outcome. Absence never proves that it failed.
	probeSettlePolls    = 15
	probeSettleInterval = time.Second
	hostNameSQL         = "SELECT hostName()"
	engineSQL           = "SELECT engine FROM system.databases WHERE name = ?"
)

// probeLookupTimeout bounds one outcome read, and probeCleanupReserve is the
// part of probeCleanupTimeout that the outcome wait never uses. A stalled
// read therefore always leaves time for the DROP and the absence check.
// Tests shorten probeLookupTimeout.
var probeLookupTimeout = 5 * time.Second

const probeCleanupReserve = 20 * time.Second

// workingDatabase returns the caller's working database. The driver has no
// default: rudder-sources owns the name and always passes it.
func workingDatabase(ctx context.Context) string {
	opts, _ := sqlconnect.ValidationOptionsFrom(ctx)
	return opts.WorkingDatabase
}

// diagnosticSettings are the settings stage 5 reads from system.settings.
var diagnosticSettings = []string{
	"async_insert", "cancel_http_readonly_queries_on_client_close", "date_time_input_format",
	"default_table_engine", "enable_analyzer", "enable_parallel_replicas", "join_use_nulls",
	"max_execution_time", "readonly", "select_sequential_consistency", "send_progress_in_http_headers",
	"session_timezone", "wait_for_async_insert",
}

var settingsSQL = "SELECT name, value, changed\nFROM system.settings\nWHERE name IN ('" +
	strings.Join(diagnosticSettings, "', '") + "')\nORDER BY name"

const (
	currentRolesSQL = "SELECT role_name FROM system.current_roles"
	roleGrantsSQL   = "SELECT granted_role_name\nFROM system.role_grants\nWHERE role_name = ?"
	userGrantsSQL   = "SELECT access_type, database, table, column, is_partial_revoke, grant_option\nFROM system.grants\nWHERE user_name = currentUser()"
	roleGrantSQL    = "SELECT access_type, database, table, column, is_partial_revoke, grant_option\nFROM system.grants\nWHERE role_name = ?"
)

// Ping checks reachability without validating materialization permissions.
func (db *DB) Ping() error { return db.PingContext(context.Background()) }

// PingContext checks reachability through the driver's transport and hello settings.
func (db *DB) PingContext(ctx context.Context) error {
	var one uint8
	ctx = clickhousequery.WithStatement(ctx, helloSettings(), clickhousequery.NewQueryID())
	return bound("ping", "", db.QueryRowContext(ctx, "SELECT 1").Scan(&one))
}

// stageErr is the only form of a validation failure. It wraps the bounded
// error, so no server text reaches the caller.
func stageErr(stage int, tag string, err error) error {
	return sqlconnect.ValidationStageError{Stage: stage, Tag: tag, Err: bound(tag, "", err)}
}

// ValidateContext runs the validation stages in order on one connection.
// Stages 1 to 4 are fatal; stage 5 only adds warnings. Each call owns its
// result.
func (db *DB) ValidateContext(ctx context.Context) (sqlconnect.ValidationResult, error) {
	var res sqlconnect.ValidationResult
	working := workingDatabase(ctx)
	if working == "" {
		return res, stageErr(3, "engine", invalid("workingDatabase", "the working database is required"))
	}
	if !namePattern.MatchString(working) {
		return res, stageErr(3, "engine", invalid("workingDatabase", nameErr))
	}
	if isBuiltInDatabase(working) || strings.EqualFold(working, db.cfg.Database) || strings.EqualFold(working, "default") {
		return res, stageErr(3, "engine", invalid("workingDatabase",
			"the working database must differ from the customer database, default, system and information_schema."))
	}
	select {
	case db.validateSem <- struct{}{}:
		defer func() { <-db.validateSem }()
	case <-ctx.Done():
		return res, stageErr(0, "network", ctx.Err())
	}
	budget := newReadBudget(ctx, validationBudget)
	openCtx, cancel := context.WithTimeout(ctx, validationOpenTimeout)
	defer cancel()
	openMaxExec := 0
	if dl, ok := openCtx.Deadline(); ok {
		if sec := time.Until(dl).Seconds(); sec > 1 {
			openMaxExec = int(sec + 5)
		}
	}
	conn, err := db.Conn(openCtx)
	if err != nil {
		return res, openFailure(err, func(code int32) string { return db.refusedOpenSetting(ctx, openMaxExec, code) })
	}
	defer func() { _ = conn.Close() }()

	// Stage 1: connect and version. It carries the control map, as the hello
	// does, so a refused driver setting is named by stage 2.
	var version, current string
	// On a warm pool db.Conn sends nothing, so this read can be the first
	// request: it runs under the same 90 s bound.
	openBudget := budget.within(validationOpenTimeout)
	versionCtx, stopVersion := openBudget.context(ctx)
	defer stopVersion()
	versionSettings := openBudget.settings(helloSettings)()
	control := driverExec{conn: conn, settings: func() map[string]any { return maps.Clone(versionSettings) }}
	if err := control.QueryRowContext(versionCtx, "SELECT version(), currentDatabase()").Scan(&version, &current); err != nil {
		return res, openFailure(err, func(code int32) string {
			return refusedStage1Setting(ctx, conn, versionSettings, code)
		})
	}
	if v, err := parseVersion(version); err != nil || less(v, versionFloor) {
		return res, stageErr(1, "version", cherr.New(cherr.CodeVersionBelowFloor, "",
			fmt.Sprintf("server version %s is below the supported floor %d.%d.%d",
				sanitizeVersion(version), versionFloor[0], versionFloor[1], versionFloor[2])))
	}
	res.ServerVersion = sanitizeVersion(version)
	if current != db.cfg.Database {
		return res, stageErr(1, "configuration", cherr.New(cherr.CodeConfigInvalid, "database",
			"the server's current database differs from the configured database"))
	}

	// Stage 2: settings.
	union := driverExec{conn: conn, settings: func() map[string]any {
		return stage2UnionSettings(int(clickhousequery.MaxRunBudget.Seconds()))
	}}
	var one uint8
	// clickhouse-go replaces max_execution_time with the remaining deadline, so the
	// check runs without a deadline and sends the run budget itself.
	budgetCtx, stopBudget := withoutDeadline(ctx)
	defer stopBudget()
	if err := union.QueryRowContext(budgetCtx, "SELECT 1").Scan(&one); err != nil {
		return res, settingFailure(budgetCtx, conn, union.settings(), err)
	}
	// The union read sends replace_running_query = 1, as a stop does. The
	// running check sends 0, so a profile that pins the setting to 1 passes
	// the union read and fails every stop. This read sends the check map.
	check := driverExec{conn: conn, settings: func() map[string]any { return targetSettings(false) }}
	if err := check.QueryRowContext(budgetCtx, "SELECT 1").Scan(&one); err != nil {
		return res, settingFailure(budgetCtx, conn, check.settings(), err)
	}

	// Stage 3: grants and engine.
	readCtx, stopReads := budget.context(ctx)
	defer stopReads()
	reads := driverExec{conn: conn, settings: budget.settings(driverScratchSettings)}
	warnings, err := db.checkGrants(readCtx, reads)
	if err != nil {
		return res, err
	}
	res.Warnings = append(res.Warnings, warnings...)
	if err := db.checkEngine(readCtx, reads, budget.settings(driverReadSettings)); err != nil {
		return res, err
	}

	// Stage 4: probe. It runs under the read budget, because clickhouse-go
	// sends max_execution_time only from a context deadline.
	if err := db.probe(readCtx, reads); err != nil {
		return res, err
	}

	// Stage 5: diagnostics, never fatal. The control map keeps the driver's
	// own settings out of the system.settings snapshot.
	diagnostics := driverExec{conn: conn, settings: budget.settings(helloSettings)}
	res.Warnings = append(res.Warnings, db.diagnostics(readCtx, diagnostics, &res)...)
	return res, nil
}

// readBudget is the time limit of the validation reads and the probe. clickhouse-go replaces
// max_execution_time with the remaining time of a context deadline plus 5 s,
// so a read runs on a context without a deadline and sends the remaining
// budget itself, as stage 2 does. A timer ends that context at the limit.
type readBudget struct{ end time.Time }

// newReadBudget ends after d, or at the deadline of ctx when that is earlier.
func newReadBudget(ctx context.Context, d time.Duration) readBudget {
	end := time.Now().Add(d)
	if dl, ok := ctx.Deadline(); ok && dl.Before(end) {
		end = dl
	}
	return readBudget{end: end}
}

// within returns the budget cut to end after d at the latest.
func (b readBudget) within(d time.Duration) readBudget {
	if end := time.Now().Add(d); end.Before(b.end) {
		return readBudget{end: end}
	}
	return b
}

// seconds is the remaining budget in whole seconds, rounded up, at least 1.
// The server reads 0 as no limit.
func (b readBudget) seconds() int {
	return max(1, int(math.Ceil(time.Until(b.end).Seconds())))
}

// settings adds the remaining budget as max_execution_time to each map from
// base, when the statement is sent.
func (b readBudget) settings(base func() map[string]any) func() map[string]any {
	return func() map[string]any {
		m := base()
		m["max_execution_time"] = b.seconds()
		return m
	}
}

// context returns ctx without its deadline. It ends when ctx ends or when the
// budget runs out.
func (b readBudget) context(ctx context.Context) (context.Context, func()) {
	c, stop := withoutDeadline(ctx)
	timer := time.AfterFunc(time.Until(b.end), stop)
	return c, func() {
		timer.Stop()
		stop()
	}
}

// checkGrants runs one CHECK GRANT per required privilege, so CH_PERMISSION
// names the failing one, then the diagnostic checks that only warn. No grant
// on a system table is checked: the driver reads none of them, so the result
// does not depend on whether the customer granted them.
func (db *DB) checkGrants(ctx context.Context, ex sqlconnect.QueryExecutor) ([]sqlconnect.ValidationWarning, error) {
	scratch := db.QuoteIdentifier(workingDatabase(ctx))
	type grant struct{ privilege, stmt string }
	var checks []grant
	for _, p := range []string{"SELECT", "INSERT", "CREATE TABLE", "DROP TABLE"} {
		checks = append(checks, grant{p, "CHECK GRANT " + p + " ON " + scratch + ".*"})
	}
	alterDelete := "CHECK GRANT ALTER DELETE ON " + scratch + ".`sync_log`"
	opts, hasOpts := sqlconnect.ValidationOptionsFrom(ctx)
	if hasOpts && opts.SyncLogPruning {
		checks = append(checks, grant{"ALTER DELETE", alterDelete})
	}
	for _, c := range checks {
		ok, err := checkGrant(ctx, ex, c.stmt)
		if err != nil {
			return nil, stageErr(3, "grant_check", err)
		}
		if !ok {
			return nil, stageErr(3, "grant_check", cherr.New(cherr.CodePermission, c.privilege, "the user lacks a required privilege"))
		}
	}
	warn := func(op string) sqlconnect.ValidationWarning {
		return sqlconnect.ValidationWarning{Info: info(cherr.CodePermission, 0), Operation: op}
	}
	var warnings []sqlconnect.ValidationWarning
	// When the run does not prune sync_log (account validation passes options only to name the
	// working database), a missing ALTER DELETE warns instead of failing.
	if !opts.SyncLogPruning {
		if ok, err := checkGrant(ctx, ex, alterDelete); err == nil && !ok {
			warnings = append(warnings, warn("check_alter_delete"))
		}
	}
	// Narrower customer grants are valid, so this check only warns.
	if ok, err := checkGrant(ctx, ex, "CHECK GRANT SELECT ON "+db.QuoteIdentifier(db.cfg.Database)+".*"); err == nil && !ok {
		warnings = append(warnings, warn("check_database_select"))
	}
	return warnings, nil
}

// checkGrant runs one CHECK GRANT. The statement accepts no FORMAT clause.
func checkGrant(ctx context.Context, ex sqlconnect.QueryExecutor, stmt string) (bool, error) {
	var v uint8
	if err := ex.QueryRowContext(ctx, stmt).Scan(&v); err != nil {
		return false, bound("grant check", "", err)
	}
	return v == 1, nil
}

// checkEngine refuses a scratch engine other than Atomic or Shared. For
// Atomic it compares the host of four connections; readSettings is the map
// of the three extra reads.
func (db *DB) checkEngine(ctx context.Context, ex sqlconnect.QueryExecutor, readSettings func() map[string]any) error {
	var engine string
	switch err := ex.QueryRowContext(ctx, engineSQL, workingDatabase(ctx)).Scan(&engine); {
	case errors.Is(err, sql.ErrNoRows):
		return stageErr(3, "engine", cherr.New(cherr.CodeConfigInvalid, "workingDatabase", "the working database does not exist"))
	case err != nil:
		return stageErr(3, "engine", err)
	}
	switch engine {
	case "Shared": // Cloud replicas differ by design, so no host comparison.
		return nil
	case "Atomic":
		if err := db.sameHost(ctx, ex, readSettings); err != nil {
			return stageErr(3, "engine", err)
		}
		return nil
	default:
		return stageErr(3, "engine", cherr.New(cherr.CodeConfigInvalid, "workingDatabase",
			"the working database engine "+engineLabel(engine)+" is not Atomic or Shared"))
	}
}

// sameHost compares hostName() on ex and on three more connections that it
// holds at the same time. It is a heuristic and can miss a load balancer.
func (db *DB) sameHost(ctx context.Context, ex sqlconnect.QueryExecutor, readSettings func() map[string]any) error {
	var first string
	if err := ex.QueryRowContext(ctx, hostNameSQL).Scan(&first); err != nil {
		return bound("host check", "", err)
	}
	conns := make([]*sql.Conn, 0, 3)
	defer func() {
		for _, c := range conns {
			_ = c.Close()
		}
	}()
	for range 3 {
		c, err := db.Conn(ctx)
		if err != nil {
			return bound("connect", "", err)
		}
		conns = append(conns, c)
	}
	for _, c := range conns {
		var host string
		if err := (driverExec{conn: c, settings: readSettings}).QueryRowContext(ctx, hostNameSQL).Scan(&host); err != nil {
			return bound("host check", "", err)
		}
		if host != first {
			return cherr.New(cherr.CodeClusterUnsupported, "", "the connections reached different hosts; a cluster behind one address is not supported")
		}
	}
	return nil
}

// openFailure maps a failure of the first request to its stage and tag.
// refused names the setting behind server code 164 or 452.
func openFailure(err error, refused func(code int32) string) error {
	i := classify(err)
	if i.ServerCode == 164 || i.ServerCode == 452 {
		e := wrap(cherr.CodePermission, refused(i.ServerCode), fixedMessages[cherr.CodePermission], err)
		e.ServerCode = i.ServerCode
		return stageErr(1, "settings", e)
	}
	switch i.Code {
	case cherr.CodeTLS:
		return stageErr(1, "tls", err)
	case cherr.CodeAuthentication:
		return stageErr(1, "authentication", err)
	case cherr.CodeHostNotAllowed, cherr.CodeDNSFailed, cherr.CodeNetwork, cherr.CodeRedirectRefused,
		cherr.CodeTimeout, cherr.CodeCancelled, cherr.CodeUnavailable:
		return stageErr(0, "network", err)
	default:
		return stageErr(1, "configuration", err)
	}
}

// refusedOpenSetting names the setting that a connection open refused with
// code. The error text is redacted, so it opens connections outside the pool
// on a deadline-free context. It checks an empty map first (for driver-added
// compression settings), then each hello setting, and finally max_execution_time
// with the value sent by the failed open. The result is always a fixed name, or "".
func (db *DB) refusedOpenSetting(ctx context.Context, openMaxExec int, code int32) string {
	if db.connector == nil {
		return ""
	}
	refusedWith := func(octx context.Context, m map[string]any) bool {
		c, err := db.connector.Connect(context.WithValue(octx, helloOverrideKey{}, m))
		if err == nil {
			_ = c.Close()
			return false
		}
		return classify(err).ServerCode == code
	}
	octx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	stop := context.AfterFunc(ctx, cancel)
	defer stop()
	timer := time.AfterFunc(validationOpenTimeout, cancel) // a deadline would add max_execution_time
	defer timer.Stop()
	if refusedWith(octx, map[string]any{}) {
		return "network_compression_method"
	}
	hello := helloSettings()
	for _, k := range slices.Sorted(maps.Keys(hello)) {
		if refusedWith(octx, map[string]any{k: hello[k]}) {
			return k
		}
	}
	if openMaxExec > 0 && refusedWith(octx, map[string]any{"max_execution_time": openMaxExec}) {
		return "max_execution_time"
	}
	return ""
}

// refusedStage1Setting names the setting that the stage 1 version query
// refused with code on an already-open connection. It probes an empty map
// first to catch driver-added compression settings (which clickhouse-go sends
// only after the handshake completes), then each setting sent by the failed
// version query.
func refusedStage1Setting(ctx context.Context, conn *sql.Conn, sent map[string]any, code int32) string {
	octx, stop := withoutDeadline(ctx)
	defer stop()
	timer := time.AfterFunc(validationOpenTimeout, stop)
	defer timer.Stop()
	refusedWith := func(m map[string]any) bool {
		qctx := clickhousequery.WithStatement(octx, m, clickhousequery.NewQueryID())
		rows, err := conn.QueryContext(qctx, "SELECT 1")
		if err != nil {
			return classify(err).ServerCode == code
		}
		defer func() { _ = rows.Close() }()
		if err := rows.Err(); err != nil {
			return classify(err).ServerCode == code
		}
		return false
	}
	if refusedWith(map[string]any{}) {
		return "network_compression_method"
	}
	for _, k := range slices.Sorted(maps.Keys(sent)) {
		if refusedWith(map[string]any{k: sent[k]}) {
			return k
		}
	}
	return ""
}

// withoutDeadline returns a context that ends when ctx ends but carries no
// deadline. clickhouse-go adds max_execution_time from a context deadline and
// overwrites the statement's own value.
func withoutDeadline(ctx context.Context) (context.Context, func()) {
	c, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, cancel)
	return c, func() {
		stop()
		cancel()
	}
}

// settingFailure maps a stage 2 failure. Codes 164 and 452 are CH_PERMISSION
// and code 115 is CH_QUERY_INVALID, each naming the refused setting.
func settingFailure(ctx context.Context, conn *sql.Conn, sent map[string]any, err error) error {
	i := classify(err)
	var code string
	switch i.ServerCode {
	case 164, 452:
		code = cherr.CodePermission
	case 115:
		code = cherr.CodeQueryInvalid
	default:
		return stageErr(2, "settings", err)
	}
	e := wrap(code, refusedSetting(ctx, conn, sent, i.ServerCode), fixedMessages[code], err)
	e.ServerCode = i.ServerCode
	return stageErr(2, "settings", e)
}

// refusedSetting finds the key of the sent map that the server refuses with
// code. The error text is redacted before it reaches the driver, so it sends
// SELECT 1 once per key, in name order, and returns the first key refused with
// the same code. The result is always a fixed key, never server text, or "".
func refusedSetting(ctx context.Context, conn *sql.Conn, full map[string]any, code int32) string {
	keys := slices.Sorted(maps.Keys(full))
	for _, k := range keys {
		single := driverExec{conn: conn, settings: func() map[string]any {
			return map[string]any{"send_progress_in_http_headers": 0, k: full[k]}
		}}
		var one uint8
		if err := single.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil && classify(err).ServerCode == code {
			return k
		}
	}
	return ""
}

// diagnostics reads the settings snapshot and the enabled-role closure. It
// never fails: a refused read only adds a warning. Stage 3 is the only
// privilege verdict, so no grant row ever produces an error.
func (db *DB) diagnostics(ctx context.Context, ex sqlconnect.QueryExecutor, res *sqlconnect.ValidationResult) []sqlconnect.ValidationWarning {
	var warnings []sqlconnect.ValidationWarning
	if rows, err := ex.QueryContext(ctx, settingsSQL); err == nil {
		known := map[string]bool{}
		for _, s := range diagnosticSettings {
			known[s] = true
		}
		for rows.Next() {
			var name, value string
			var changed uint8
			// The read sends max_execution_time itself, so that row shows the
			// read's own limit, not the user's default.
			if rows.Scan(&name, &value, &changed) == nil && changed == 1 && known[name] && name != "max_execution_time" {
				warnings = append(warnings, sqlconnect.ValidationWarning{Info: sqlconnect.ErrorInfo{Category: "configuration"}, Operation: "settings_snapshot"})
			}
		}
		_ = rows.Err() // a broken snapshot read only loses warnings
		_ = rows.Close()
	}
	res.GrantsChecked = false
	if err := readRoleClosure(ctx, ex); err != nil {
		return append(warnings, sqlconnect.ValidationWarning{Info: classify(err), Operation: "inspect_grants"})
	}
	res.GrantsChecked = true
	return warnings
}

// readRoleClosure walks the role closure with a queue and a visited set, then
// reads the grants of the user and of every role. Every name is bound.
func readRoleClosure(ctx context.Context, ex sqlconnect.QueryExecutor) error {
	queue, err := readNames(ctx, ex, currentRolesSQL)
	if err != nil {
		return err
	}
	visited := map[string]bool{}
	var order []string
	for len(queue) > 0 {
		role := queue[0]
		queue = queue[1:]
		if visited[role] {
			continue
		}
		visited[role] = true
		order = append(order, role)
		granted, err := readNames(ctx, ex, roleGrantsSQL, role)
		if err != nil {
			return err
		}
		queue = append(queue, granted...)
	}
	if err := drain(ctx, ex, userGrantsSQL); err != nil {
		return err
	}
	for _, role := range order {
		if err := drain(ctx, ex, roleGrantSQL, role); err != nil {
			return err
		}
	}
	return nil
}

func readNames(ctx context.Context, ex sqlconnect.QueryExecutor, q string, args ...any) ([]string, error) {
	rows, err := ex.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// drain reads every row of q and keeps none: the rows are diagnostics only.
func drain(ctx context.Context, ex sqlconnect.QueryExecutor, q string, args ...any) error {
	rows, err := ex.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
	}
	return rows.Err()
}

// probeCleanup drops the probe table. Probe registers it before the CREATE.
type probeCleanup struct {
	db      *DB
	ref     sqlconnect.RelationRef
	created bool // true after an acknowledged CREATE; false for an unknown outcome
	// createID is the query id of a CREATE with an unknown outcome. That
	// CREATE can still be in transit, so the DROP waits until it is over.
	createID  string
	createErr error // the CREATE's own error; the failure keeps its server code
	// acquire gives the connection for each step. In production it is the
	// validation's own connection while that stays usable, so a busy pool
	// cannot starve the cleanup, and a fresh pool connection after
	// database/sql has closed it.
	acquire func(ctx context.Context) (sqlconnect.QueryExecutor, func(), error)
	policy  sqlconnect.VisibilityPolicy
	// running replaces DB.checkRunning in unit tests. The running check goes
	// to the control pool: it must run under createID, and acquire gives a
	// connection that sends its own query ids.
	running func(ctx context.Context, queryID string) (bool, error)
}

// run drops the probe on a context detached from the caller, so a caller
// cancellation still removes it. Every failure is CH_SCRATCH_CLEANUP_FAILED.
func (c probeCleanup) run(parent context.Context) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), probeCleanupTimeout)
	defer cancel()
	failed := func(err error) error { return c.failure("the probe table could not be removed", err) }
	stmt := "DROP TABLE " + c.db.QuoteTable(c.ref) + " SYNC"
	if !c.created {
		stmt = "DROP TABLE IF EXISTS " + c.db.QuoteTable(c.ref) + " SYNC"
	}
	unresolved := c.createID != "" && !c.createSettled(ctx)
	if err := c.step(ctx, func(ex sqlconnect.QueryExecutor) error {
		_, err := ex.ExecContext(ctx, stmt)
		return err
	}); err != nil {
		return failed(err)
	}
	if err := c.step(ctx, func(ex sqlconnect.QueryExecutor) error {
		return c.db.AwaitTableAbsent(ctx, ex, c.ref, c.policy)
	}); err != nil {
		return failed(err)
	}
	if unresolved {
		// The DROP ran, but the CREATE can still land after it. The failure
		// carries the server code of the CREATE's own error.
		e := wrap(cherr.CodeOutcomeUnknown, "", "the probe CREATE outcome is still unknown, so the probe table can still appear", withoutContext(c.createErr))
		e.ServerCode = classify(withoutContext(c.createErr)).ServerCode
		return c.failure("the probe table was dropped, but the CREATE can still create it", e)
	}
	return nil
}

// failure is the CH_SCRATCH_CLEANUP_FAILED stage error. It keeps the server
// code of its cause.
func (c probeCleanup) failure(detail string, err error) error {
	cause := withoutContext(err)
	e := wrap(cherr.CodeScratchCleanupFailed, c.ref.Name, detail, cause)
	e.ServerCode = classify(cause).ServerCode
	return stageErr(4, "scratch_cleanup", e)
}

// withoutContext drops a context error from a cleanup failure's cause. classify
// checks context errors first, so a chained one would report a cancel or a
// timeout and hide that the probe table can remain. The server exception stays.
func withoutContext(err error) error {
	if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if ex, ok := errors.AsType[*ch.Exception](err); ok {
		return ex
	}
	return nil
}

// step runs fn on the connection from acquire and releases it after. It
// never replays a statement: each step asks acquire again, so a connection
// that an earlier step broke is not reused.
func (c probeCleanup) step(ctx context.Context, fn func(ex sqlconnect.QueryExecutor) error) error {
	ex, done, err := c.acquire(ctx)
	if err != nil {
		return err
	}
	defer done()
	return fn(ex)
}

// createSettled waits for an unknown-outcome CREATE to end before the DROP.
// A table seen after the running check is false proves that it landed.
// Absence does not prove failure: the CREATE may be in flight or on another
// replica. Polls are bounded by probeSettlePolls, probeLookupTimeout and the
// cleanup reserve. Without positive evidence it returns false.
func (c probeCleanup) createSettled(ctx context.Context) bool {
	for i := range probeSettlePolls {
		if dl, ok := ctx.Deadline(); ok && time.Until(dl) < probeCleanupReserve {
			return false
		}
		lctx, stop := context.WithTimeout(ctx, probeLookupTimeout)
		running, err := c.isRunning(lctx)
		exists := false
		if err == nil && !running {
			err = c.step(lctx, func(ex sqlconnect.QueryExecutor) error {
				var uuid string
				switch err := ex.QueryRowContext(lctx, visibilitySQL, c.ref.Schema, c.ref.Name).Scan(&uuid); {
				case errors.Is(err, sql.ErrNoRows):
					return nil
				case err != nil:
					return err
				}
				exists = true
				return nil
			})
		}
		stop()
		switch {
		case err != nil:
			return false
		case exists:
			return true
		}
		if i == probeSettlePolls-1 {
			return false
		}
		if sleep(ctx, probeSettleInterval) != nil {
			return false
		}
	}
	return false
}

// isRunning runs the running check for the CREATE. Unit tests replace it
// through running.
func (c probeCleanup) isRunning(ctx context.Context) (bool, error) {
	if c.running != nil {
		return c.running(ctx, c.createID)
	}
	return c.db.checkRunning(ctx, c.createID)
}

// cleanupAcquire returns the probe cleanup's connection source: the
// validation's own connection while it stays usable, so a busy pool cannot
// starve the cleanup, else a fresh pool connection. database/sql closes a
// connection whose driver returned driver.ErrBadConn, and Raw then reports
// sql.ErrConnDone.
func (db *DB) cleanupAcquire(own driverExec) func(context.Context) (sqlconnect.QueryExecutor, func(), error) {
	return func(ctx context.Context) (sqlconnect.QueryExecutor, func(), error) {
		if own.conn.Raw(func(any) error { return nil }) == nil {
			return own, func() {}, nil
		}
		fresh, err := db.Conn(ctx)
		if err != nil {
			return nil, nil, err
		}
		return driverExec{conn: fresh, settings: driverScratchSettings}, func() { _ = fresh.Close() }, nil
	}
}

// probe creates, fills, reads and drops one table with a random name. The
// CREATE is plain: an existing table with the name fails the stage.
func (db *DB) probe(ctx context.Context, ex driverExec) (err error) {
	var b [8]byte
	_, _ = rand.Read(b[:])
	ref := sqlconnect.NewRelationRef("_rudder_probe_"+hex.EncodeToString(b[:]), sqlconnect.WithSchema(workingDatabase(ctx)))
	t := db.QuoteTable(ref)
	cleanup := probeCleanup{
		db: db, ref: ref,
		acquire: db.cleanupAcquire(ex),
	}
	registered := false
	defer func() {
		if !registered {
			return
		}
		if cerr := cleanup.run(ctx); cerr != nil {
			err = cerr // a cleanup failure wins
		}
	}()
	fail := func(e error) error { return stageErr(4, "scratch_write", e) }
	createID := clickhousequery.NewQueryID()
	if _, cerr := ex.execAs(ctx, createID, "CREATE TABLE "+t+" (probe UInt8)\nENGINE = MergeTree\nORDER BY tuple()"); cerr != nil {
		// An unknown outcome may have created the table, or may still create
		// it: wait for the CREATE, then reconcile with DROP TABLE IF EXISTS.
		// A CREATE that the server ended needs no cleanup.
		registered = !createEnded(cerr)
		cleanup.createID = createID
		cleanup.createErr = cerr
		return fail(cerr)
	}
	registered, cleanup.created = true, true
	if _, werr := db.AwaitTable(ctx, ex, ref, "", sqlconnect.VisibilityPolicy{}); werr != nil {
		return fail(werr)
	}
	if _, werr := ex.ExecContext(ctx, "INSERT INTO "+t+" VALUES (1)"); werr != nil {
		return fail(werr)
	}
	var value uint8
	werr := retryVisibleRead(ctx, sqlconnect.VisibilityPolicy{}, func(rctx context.Context) error {
		return ex.QueryRowContext(rctx, "SELECT probe FROM "+t).Scan(&value)
	})
	if werr == nil && value != 1 {
		werr = cherr.New(cherr.CodeSchemaMismatch, "probe", "the probe read returned a value that differs from the written value")
	}
	if werr != nil {
		return fail(werr)
	}
	return nil
}

// createEnded reports a server error that proves the CREATE ended and can
// no longer create the table. A refusal, a limit or an invalid statement ends
// it. A timeout, a cancel, a lost connection, a Keeper fault or an internal
// error can leave the CREATE queued or running after the answer, so those keep
// the cleanup.
func createEnded(err error) bool {
	ex, ok := errors.AsType[*ch.Exception](err)
	if !ok {
		return false
	}
	switch classify(err).Code {
	case cherr.CodeTimeout, cherr.CodeNetwork, cherr.CodeCancelled, cherr.CodeUnavailable, cherr.CodeOutcomeUnknown:
		return false
	}
	switch ex.Code {
	// UNEXPECTED_END_OF_FILE, ATTEMPT_TO_READ_AFTER_EOF, LOGICAL_ERROR,
	// NO_ZOOKEEPER, ABORTED, UNFINISHED, SYSTEM_ERROR, KEEPER_EXCEPTION,
	// POCO_EXCEPTION, STD_EXCEPTION, UNKNOWN_EXCEPTION.
	case 3, 32, 49, 225, 236, 341, 425, 999, 1000, 1001, 1002:
		return false
	}
	return true
}

// parseVersion reads the first three numeric parts of a server version.
func parseVersion(s string) ([3]int, error) {
	var v [3]int
	parts := strings.Split(s, ".")
	if len(parts) < 3 {
		return v, fmt.Errorf("version has fewer than three parts")
	}
	for i := range 3 {
		n, err := strconv.Atoi(parts[i])
		if err != nil || n < 0 {
			return v, fmt.Errorf("version part %d is not a number", i)
		}
		v[i] = n
	}
	return v, nil
}

func less(a, b [3]int) bool {
	for i := range 3 {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return false
}

// versionRE is the whole shape of a ClickHouse version string.
var versionRE = regexp.MustCompile(`^[0-9]{1,4}(\.[0-9]{1,8}){2,3}$`)

// sanitizeVersion returns s when it is a complete version string, else a
// fixed label, so a hostile server cannot put text (or digits taken from
// text) into an error through version().
func sanitizeVersion(s string) string {
	if versionRE.MatchString(s) {
		return s
	}
	return "(unrecognized)"
}

// knownEngines are the database engine names an error may repeat. Any other
// answer is server-controlled text and is never shown.
var knownEngines = map[string]bool{
	"Ordinary": true, "Lazy": true, "Memory": true, "Replicated": true, "MySQL": true,
	"MaterializedMySQL": true, "PostgreSQL": true, "MaterializedPostgreSQL": true, "SQLite": true,
	"DataLakeCatalog": true, "Backup": true, "Filesystem": true, "S3": true, "HDFS": true,
	"Dictionary": true, "Overlay": true,
}

// engineLabel returns the engine name when it is a known engine, else a fixed
// label.
func engineLabel(engine string) string {
	if knownEngines[engine] {
		return engine
	}
	return "(unrecognized)"
}
