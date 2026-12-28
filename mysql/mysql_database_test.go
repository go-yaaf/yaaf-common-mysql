package mysql

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

// region Test entity --------------------------------------------------------------------------------------------------

type testHero struct {
	entity.BaseEntity
	Name  string `json:"name"`
	Score int    `json:"score"`
	table string
	key   string
}

func (h *testHero) TABLE() string {
	if h.table != "" {
		return h.table
	}
	return "hero"
}

func (h *testHero) KEY() string  { return h.key }
func (h *testHero) NAME() string { return h.Name }

func newTestHeroFactory(tbl string) entity.EntityFactory {
	return func() entity.Entity {
		return &testHero{table: tbl}
	}
}

// endregion

// region Mock SQL driver ----------------------------------------------------------------------------------------------

type recordedExec struct {
	query string
	args  []driver.NamedValue
	inTx  bool
}

type mockDBState struct {
	mu          sync.Mutex
	pingErr     error
	pingCalls   int
	execs       []recordedExec
	queries     []recordedExec
	beginErr    error
	commitErr   error
	commits     int
	rollbacks   int
	rowsClosed  int
	execHandler func(query string, args []driver.NamedValue, inTx bool) (driver.Result, error)
	qryHandler  func(query string, args []driver.NamedValue) (driver.Rows, error)
}

func (s *mockDBState) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pingErr = nil
	s.pingCalls = 0
	s.execs = nil
	s.queries = nil
	s.beginErr = nil
	s.commitErr = nil
	s.commits = 0
	s.rollbacks = 0
	s.rowsClosed = 0
	s.execHandler = nil
	s.qryHandler = nil
}

type mockConnector struct {
	state *mockDBState
}

func (c *mockConnector) Connect(context.Context) (driver.Conn, error) {
	return &mockConn{state: c.state}, nil
}

func (c *mockConnector) Driver() driver.Driver { return nil }

type mockConn struct {
	state *mockDBState
	inTx  bool
}

func (c *mockConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unused")
}

func (c *mockConn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	return &mockStmt{conn: c, query: query}, nil
}

func (c *mockConn) Close() error { return nil }

func (c *mockConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *mockConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	if c.state.beginErr != nil {
		return nil, c.state.beginErr
	}
	c.inTx = true
	return &mockTx{conn: c}, nil
}

func (c *mockConn) Ping(context.Context) error {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.pingCalls++
	return c.state.pingErr
}

func (c *mockConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	inTx := c.inTx
	c.state.execs = append(c.state.execs, recordedExec{query: query, args: args, inTx: inTx})
	handler := c.state.execHandler
	c.state.mu.Unlock()

	if handler != nil {
		return handler(query, args, inTx)
	}
	return driver.RowsAffected(1), nil
}

func (c *mockConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	c.state.queries = append(c.state.queries, recordedExec{query: query, args: args, inTx: c.inTx})
	handler := c.state.qryHandler
	c.state.mu.Unlock()

	if handler != nil {
		return handler(query, args)
	}
	return &mockRows{state: c.state, cols: []string{"id", "data"}}, nil
}

type mockStmt struct {
	conn  *mockConn
	query string
}

func (s *mockStmt) Close() error  { return nil }
func (s *mockStmt) NumInput() int { return -1 }

func (s *mockStmt) Exec([]driver.Value) (driver.Result, error) {
	return nil, errors.New("unused")
}

func (s *mockStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

func (s *mockStmt) Query([]driver.Value) (driver.Rows, error) {
	return nil, errors.New("unused")
}

func (s *mockStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

type mockTx struct {
	conn *mockConn
}

func (t *mockTx) Commit() error {
	t.conn.inTx = false
	t.conn.state.mu.Lock()
	defer t.conn.state.mu.Unlock()
	if t.conn.state.commitErr != nil {
		return t.conn.state.commitErr
	}
	t.conn.state.commits++
	return nil
}

func (t *mockTx) Rollback() error {
	t.conn.inTx = false
	t.conn.state.mu.Lock()
	defer t.conn.state.mu.Unlock()
	t.conn.state.rollbacks++
	return nil
}

type mockRows struct {
	state    *mockDBState
	cols     []string
	colTypes []string
	data     [][]driver.Value
	idx      int
	iterErr  error
}

func (r *mockRows) Columns() []string { return r.cols }

func (r *mockRows) ColumnTypeDatabaseTypeName(index int) string {
	if index < len(r.colTypes) {
		return r.colTypes[index]
	}
	return "VARCHAR"
}

func (r *mockRows) Close() error {
	r.state.mu.Lock()
	r.state.rowsClosed++
	r.state.mu.Unlock()
	return nil
}

func (r *mockRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.data) {
		if r.iterErr != nil {
			return r.iterErr
		}
		return io.EOF
	}
	copy(dest, r.data[r.idx])
	r.idx++
	return nil
}

func newMockDB(t *testing.T) (*MySqlDatabase, *mockDBState) {
	t.Helper()
	state := &mockDBState{}
	sqlDB := sql.OpenDB(&mockConnector{state: state})
	t.Cleanup(func() { _ = sqlDB.Close() })
	return &MySqlDatabase{pgDb: sqlDB}, state
}

// endregion

// region Configuration & helper tests ---------------------------------------------------------------------------------

func TestDBConfigConnectionString(t *testing.T) {
	t.Run("IPv4 with special password characters", func(t *testing.T) {
		cfg := &DBConfig{
			Username: "alice",
			Password: "p@ss:word/1?x=2",
			Host:     "127.0.0.1",
			Port:     3306,
			DBName:   "appdb",
		}
		dsn := cfg.ConnectionString()
		parsed, err := mysqldriver.ParseDSN(dsn)
		require.NoError(t, err)
		assert.Equal(t, "alice", parsed.User)
		assert.Equal(t, "p@ss:word/1?x=2", parsed.Passwd)
		assert.Equal(t, "127.0.0.1:3306", parsed.Addr)
		assert.Equal(t, "appdb", parsed.DBName)
		assert.True(t, parsed.ParseTime)
		assert.True(t, parsed.ClientFoundRows)
	})

	t.Run("IPv6 host bracketed properly", func(t *testing.T) {
		cfg := &DBConfig{
			Username: "bob",
			Password: "pw",
			Host:     "::1",
			Port:     3307,
			DBName:   "db",
		}
		parsed, err := mysqldriver.ParseDSN(cfg.ConnectionString())
		require.NoError(t, err)
		assert.Equal(t, "[::1]:3307", parsed.Addr)
	})
}

func TestParseConnectionString(t *testing.T) {
	t.Run("valid URI without SSH", func(t *testing.T) {
		dbCfg, sshCfg, err := parseConnectionString("mysql://alice:s3cr3t@127.0.0.1:3306/appdb?application_name=myapp")
		require.NoError(t, err)
		assert.Nil(t, sshCfg)
		assert.Equal(t, "alice", dbCfg.Username)
		assert.Equal(t, "s3cr3t", dbCfg.Password)
		assert.Equal(t, "127.0.0.1", dbCfg.Host)
		assert.Equal(t, 3306, dbCfg.Port)
		assert.Equal(t, "appdb", dbCfg.DBName)
		assert.Equal(t, "myapp", dbCfg.AppName)
	})

	t.Run("missing userinfo does not panic", func(t *testing.T) {
		dbCfg, _, err := parseConnectionString("mysql://127.0.0.1:3306/appdb")
		require.NoError(t, err)
		assert.Empty(t, dbCfg.Username)
		assert.Empty(t, dbCfg.Password)
	})

	t.Run("invalid scheme", func(t *testing.T) {
		_, _, err := parseConnectionString("postgres://user:pass@localhost:5432/db")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "mysql")
	})

	t.Run("invalid port redacts password", func(t *testing.T) {
		_, _, err := parseConnectionString("mysql://user:supersecret@localhost:99999/db")
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "supersecret")
	})

	t.Run("parse error redacts password", func(t *testing.T) {
		_, _, err := parseConnectionString("://user:supersecret@localhost:3306/db")
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "supersecret")
	})

	t.Run("SSH config parses key file, known_hosts, and insecure opt-in", func(t *testing.T) {
		_, sshCfg, err := parseConnectionString("mysql://user:pass@db:3306/app?ssh_host=bastion&ssh_user=ops&ssh_pwd=pw&ssh_key_file=/tmp/k&ssh_known_hosts=/tmp/kh&ssh_insecure_ignore_host_key=true")
		require.NoError(t, err)
		require.NotNil(t, sshCfg)
		assert.Equal(t, "bastion", sshCfg.Host)
		assert.Equal(t, 22, sshCfg.Port)
		assert.Equal(t, "ops", sshCfg.Username)
		assert.Equal(t, "pw", sshCfg.Password)
		assert.Equal(t, "/tmp/k", sshCfg.KeyFile)
		assert.Equal(t, "/tmp/kh", sshCfg.KnownHostsFile)
		assert.True(t, sshCfg.InsecureIgnoreHostKey)
	})

	t.Run("invalid ssh_port returns error", func(t *testing.T) {
		_, _, err := parseConnectionString("mysql://user:pass@db:3306/app?ssh_host=bastion&ssh_port=abc")
		require.Error(t, err)
	})

	t.Run("invalid ssh_insecure_ignore_host_key returns error", func(t *testing.T) {
		_, _, err := parseConnectionString("mysql://user:pass@db:3306/app?ssh_host=bastion&ssh_insecure_ignore_host_key=maybe")
		require.Error(t, err)
	})
}

func TestResolveHostKeyCallback(t *testing.T) {
	t.Run("missing known_hosts fails by default", func(t *testing.T) {
		_, err := resolveHostKeyCallback(&SSHConfig{KnownHostsFile: filepath.Join(t.TempDir(), "missing_known_hosts")})
		require.Error(t, err)
	})

	t.Run("explicit HostKeyCallback is returned", func(t *testing.T) {
		called := false
		cb := func(string, net.Addr, ssh.PublicKey) error {
			called = true
			return nil
		}
		got, err := resolveHostKeyCallback(&SSHConfig{HostKeyCallback: cb})
		require.NoError(t, err)
		require.NoError(t, got("h", nil, nil))
		assert.True(t, called)
	})

	t.Run("valid known_hosts file loads successfully", func(t *testing.T) {
		pub, _, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		sshPub, err := ssh.NewPublicKey(pub)
		require.NoError(t, err)

		khPath := filepath.Join(t.TempDir(), "known_hosts")
		line := knownhosts.Line([]string{"bastion.example.com"}, sshPub) + "\n"
		require.NoError(t, os.WriteFile(khPath, []byte(line), 0o600))

		cb, err := resolveHostKeyCallback(&SSHConfig{KnownHostsFile: khPath})
		require.NoError(t, err)
		require.NotNil(t, cb)
		require.NoError(t, cb("bastion.example.com:22", &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 22}, sshPub))
	})

	t.Run("explicit insecure opt-in succeeds", func(t *testing.T) {
		cb, err := resolveHostKeyCallback(&SSHConfig{InsecureIgnoreHostKey: true})
		require.NoError(t, err)
		require.NotNil(t, cb)
	})
}

func TestValidateIdentifierAndJSONPath(t *testing.T) {
	valid := []string{"hero", "heroes_2026", "schema.table", "tenant-1", "meta.tag-1"}
	for _, id := range valid {
		assert.NoError(t, validateIdentifier(id), "expected valid: %s", id)
	}

	invalid := []string{
		"",
		strings.Repeat("a", maxIdentifierLen+1),
		".leading",
		"trailing.",
		"double..dot",
		`users"; DROP TABLE x--`,
		"a' OR '1'='1",
		"table name",
		"tbl;delete",
		"tbl\x00name",
	}
	for _, id := range invalid {
		assert.Error(t, validateIdentifier(id), "expected invalid: %q", id)
	}

	assert.Equal(t, `$."name"`, jsonPath("name"))
	assert.Equal(t, `$."meta"."tag-1"`, jsonPath("meta.tag-1"))
	assert.Equal(t, "?", sqlPlaceholders(1))
	assert.Equal(t, "?, ?, ?", sqlPlaceholders(3))
}

func TestTableName(t *testing.T) {
	assert.Equal(t, "hero", tableName("hero"))
	assert.Equal(t, "hero", tableName("hero", "acct1"))
	assert.Equal(t, "events_acct1_eu", tableName("events_{{0}}_{{1}}", "acct1", "eu"))
	assert.Equal(t, "events_acct1", tableName("events_{{accountId}}", "acct1"))

	now := time.Now()
	got := tableName("logs_{{year}}_{{month}}", "acct1")
	assert.Equal(t, "logs_"+now.Format("2006")+"_"+now.Format("01"), got)
}

func TestConnectSSHKeyValidation(t *testing.T) {
	t.Run("empty key file", func(t *testing.T) {
		_, err := connectSSH(&SSHConfig{Host: "127.0.0.1", Port: 22, Username: "u"})
		require.Error(t, err)
	})

	t.Run("nonexistent key file", func(t *testing.T) {
		_, err := connectSSH(&SSHConfig{Host: "127.0.0.1", Port: 22, Username: "u", KeyFile: filepath.Join(t.TempDir(), "missing")})
		require.Error(t, err)
	})

	t.Run("oversized key file rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "big.key")
		require.NoError(t, os.WriteFile(p, make([]byte, maxSSHKeyFileSize+10), 0o600))
		_, err := connectSSH(&SSHConfig{Host: "127.0.0.1", Port: 22, Username: "u", KeyFile: p})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "exceeds maximum allowed size")
	})
}

func TestCreateSSHTunnelCloseAndCopyConn(t *testing.T) {
	listener, err := createSSHTunnel(nil, &DBConfig{Host: "127.0.0.1", Port: 3306})
	require.NoError(t, err)
	require.NoError(t, listener.Close())

	c1a, c1b := net.Pipe()
	c2a, c2b := net.Pipe()

	done := make(chan struct{})
	go func() {
		defer close(done)
		copyConn(c1b, c2a)
	}()

	msg := []byte("ping")
	errCh := make(chan error, 1)
	go func() {
		_, wErr := c1a.Write(msg)
		_ = c1a.Close()
		errCh <- wErr
	}()

	buf := make([]byte, len(msg))
	_, rErr := io.ReadFull(c2b, buf)
	_ = c2b.Close()

	require.NoError(t, <-errCh)
	require.NoError(t, rErr)
	assert.Equal(t, msg, buf)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("copyConn did not exit cleanly")
	}
}

func TestPingAndClose(t *testing.T) {
	db, state := newMockDB(t)

	require.NoError(t, db.Ping(nil, 2, 0)) //nolint:staticcheck // testing nil-context safety

	state.reset()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := db.Ping(ctx, 3, 1)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 0, state.pingCalls)

	state.reset()
	pingErr := errors.New("db down")
	state.pingErr = pingErr
	start := time.Now()
	err = db.Ping(context.Background(), 2, 0)
	require.ErrorIs(t, err, pingErr)
	assert.Equal(t, 2, state.pingCalls)
	assert.Less(t, time.Since(start), time.Second)

	closeErr := errors.New("listener close failed")
	db.tunnel = &errListener{err: closeErr}
	assert.ErrorIs(t, db.Close(), closeErr)
}

type errListener struct {
	err error
}

func (l *errListener) Accept() (net.Conn, error) { return nil, net.ErrClosed }
func (l *errListener) Close() error              { return l.err }
func (l *errListener) Addr() net.Addr            { return nil }

// endregion

// region CRUD & bulk tests --------------------------------------------------------------------------------------------

func TestCRUDOperations(t *testing.T) {
	db, state := newMockDB(t)
	ctx := context.Background()
	factory := newTestHeroFactory("hero")

	heroJSON := `{"id":"h1","name":"Batman","score":100}`
	state.qryHandler = func(string, []driver.NamedValue) (driver.Rows, error) {
		return &mockRows{
			state: state,
			cols:  []string{"id", "data"},
			data:  [][]driver.Value{{"h1", heroJSON}},
		}, nil
	}

	ent, err := db.Get(ctx, factory, "h1")
	require.NoError(t, err)
	assert.Equal(t, "Batman", ent.(*testHero).Name)

	exists, err := db.Exists(ctx, factory, "h1")
	require.NoError(t, err)
	assert.True(t, exists)

	// List expands IDs into MySQL IN (?, ?) without passing raw []string to database/sql.
	list, err := db.List(ctx, factory, []string{"h1", "h2"})
	require.NoError(t, err)
	require.Len(t, list, 1)
	lastQ := state.queries[len(state.queries)-1]
	assert.Equal(t, "SELECT `id`, `data` FROM `hero` WHERE `id` IN (?, ?)", lastQ.query)
	require.Len(t, lastQ.args, 2)

	// Insert with 0 rows affected returns an error.
	state.execHandler = func(string, []driver.NamedValue, bool) (driver.Result, error) {
		return driver.RowsAffected(0), nil
	}
	_, err = db.Insert(ctx, &testHero{BaseEntity: entity.BaseEntity{Id: "h1"}, Name: "Batman"})
	require.Error(t, err)

	// Normal insert/update/upsert/delete/setField use MySQL syntax and arg order.
	state.execHandler = nil
	_, err = db.Insert(ctx, &testHero{BaseEntity: entity.BaseEntity{Id: "h2"}, Name: "Superman"})
	require.NoError(t, err)

	_, err = db.Update(ctx, &testHero{BaseEntity: entity.BaseEntity{Id: "h2"}, Name: "Superman"})
	require.NoError(t, err)
	updateRec := state.execs[len(state.execs)-1]
	assert.Equal(t, "UPDATE `hero` SET `data` = ? WHERE `id` = ?", updateRec.query)
	assert.Equal(t, "h2", updateRec.args[1].Value, "id must be second arg in MySQL UPDATE")

	_, err = db.Upsert(ctx, &testHero{BaseEntity: entity.BaseEntity{Id: "h2"}, Name: "Superman"})
	require.NoError(t, err)
	upsertRec := state.execs[len(state.execs)-1]
	assert.Contains(t, upsertRec.query, "ON DUPLICATE KEY UPDATE")
	require.Len(t, upsertRec.args, 3)

	require.NoError(t, db.SetField(ctx, factory, "h1", "score", 99))
	setFieldRec := state.execs[len(state.execs)-1]
	assert.Equal(t, "UPDATE `hero` SET `data` = JSON_SET(`data`, '$.\"score\"', CAST(? AS JSON)) WHERE `id` = ?", setFieldRec.query)
	assert.Equal(t, "99", setFieldRec.args[0].Value)
	assert.Equal(t, "h1", setFieldRec.args[1].Value)

	require.NoError(t, db.Delete(ctx, factory, "h1"))

	_, err = db.BulkDelete(ctx, factory, []string{"h1", "h2"})
	require.NoError(t, err)
	bulkDelRec := state.execs[len(state.execs)-1]
	assert.Equal(t, "DELETE FROM `hero` WHERE `id` IN (?, ?)", bulkDelRec.query)

	// SQL injection rejected on table and field identifiers.
	badFactory := newTestHeroFactory(`hero"; DROP TABLE x--`)
	_, err = db.Get(ctx, badFactory, "h1")
	require.Error(t, err)
	err = db.SetField(ctx, factory, "h1", `name', 'x')--`, "v")
	require.Error(t, err)
	err = db.DropTable(ctx, `hero"; DROP TABLE x--`)
	require.Error(t, err)
	err = db.PurgeTable(ctx, `hero"; DROP TABLE x--`)
	require.Error(t, err)
	err = db.ExecuteDDL(ctx, map[string][]string{"hero": {"bad field"}})
	require.Error(t, err)
}

func TestExecuteDDLIdempotent(t *testing.T) {
	db, state := newMockDB(t)
	ctx := context.Background()

	// Duplicate index name (MySQL error 1061) is ignored cleanly.
	state.execHandler = func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
		if strings.HasPrefix(query, "CREATE INDEX ") {
			return nil, &mysqldriver.MySQLError{Number: mysqlErrDupKeyName, Message: "Duplicate key name"}
		}
		return driver.RowsAffected(0), nil
	}
	require.NoError(t, db.ExecuteDDL(ctx, map[string][]string{"hero": {"name"}}))

	// Other MySQL errors still fail.
	otherErr := &mysqldriver.MySQLError{Number: 1146, Message: "Table doesn't exist"}
	state.execHandler = func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
		if strings.HasPrefix(query, "CREATE INDEX ") {
			return nil, otherErr
		}
		return driver.RowsAffected(0), nil
	}
	require.ErrorIs(t, db.ExecuteDDL(ctx, map[string][]string{"hero": {"name"}}), otherErr)
}

func TestBulkTransactionalAndTempTable(t *testing.T) {
	db, state := newMockDB(t)
	ctx := context.Background()
	factory := newTestHeroFactory("hero")
	heroes := []entity.Entity{
		&testHero{BaseEntity: entity.BaseEntity{Id: "1"}, Name: "A"},
		&testHero{BaseEntity: entity.BaseEntity{Id: "2"}, Name: "B"},
	}

	affected, err := db.BulkUpdate(ctx, heroes)
	require.NoError(t, err)
	assert.Equal(t, int64(2), affected)
	assert.Equal(t, 1, state.commits)
	for _, ex := range state.execs {
		assert.True(t, ex.inTx, "expected BulkUpdate exec to run inside transaction")
	}

	state.reset()
	execErr := errors.New("boom")
	state.execHandler = func(string, []driver.NamedValue, bool) (driver.Result, error) {
		return nil, execErr
	}
	_, err = db.BulkUpsert(ctx, heroes)
	require.ErrorIs(t, err, execErr)
	assert.Equal(t, 1, state.rollbacks)
	assert.Equal(t, 0, state.commits)

	// BulkSetFields cleans up temporary table even if INSERT fails.
	state.reset()
	insertErr := errors.New("insert failed")
	state.execHandler = func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
		if strings.HasPrefix(query, "INSERT INTO ") {
			return nil, insertErr
		}
		return driver.RowsAffected(1), nil
	}
	_, err = db.BulkSetFields(ctx, factory, "score", map[string]any{"1": 42})
	require.ErrorIs(t, err, insertErr)
	var dropped bool
	for _, ex := range state.execs {
		if strings.HasPrefix(ex.query, "DROP TEMPORARY TABLE IF EXISTS ") {
			dropped = true
		}
	}
	assert.True(t, dropped, "expected temporary table to be dropped on insert error")

	// Concurrent BulkSetFields calls use unique temporary table names.
	state.reset()
	var wg sync.WaitGroup
	tmpNames := make(map[string]struct{})
	var mu sync.Mutex
	var sawInnerJoin bool
	state.execHandler = func(query string, _ []driver.NamedValue, _ bool) (driver.Result, error) {
		if strings.HasPrefix(query, "CREATE TEMPORARY TABLE ") {
			name := strings.Fields(query)[3]
			mu.Lock()
			tmpNames[name] = struct{}{}
			mu.Unlock()
		}
		if strings.Contains(query, " INNER JOIN ") && strings.Contains(query, "JSON_SET") {
			mu.Lock()
			sawInnerJoin = true
			mu.Unlock()
		}
		return driver.RowsAffected(1), nil
	}
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, e := db.BulkSetFields(ctx, factory, "score", map[string]any{"1": 10})
			assert.NoError(t, e)
		}()
	}
	wg.Wait()
	assert.Len(t, tmpNames, 10)
	assert.True(t, sawInnerJoin)
}

func TestExecuteQuery(t *testing.T) {
	db, state := newMockDB(t)
	ctx := context.Background()

	state.qryHandler = func(string, []driver.NamedValue) (driver.Rows, error) {
		return &mockRows{
			state:    state,
			cols:     []string{"name", "age"},
			colTypes: []string{"VARCHAR", "INT"},
			data:     [][]driver.Value{{"Ada", int64(36)}},
		}, nil
	}

	rows, err := db.ExecuteQuery(ctx, "src", "SELECT name, age FROM t")
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, "Ada", rows[0]["name"])
	assert.Equal(t, int64(36), rows[0]["age"])
	assert.Equal(t, 1, state.rowsClosed)
}

// endregion

// region Query builder & execution tests ------------------------------------------------------------------------------

func TestSelectFieldValidation(t *testing.T) {
	got, err := parseSelectField("id", 0)
	require.NoError(t, err)
	assert.Equal(t, "`id` AS `field0`", got)

	got, err = parseSelectField("name as hero_name", 1)
	require.NoError(t, err)
	assert.Equal(t, "JSON_UNQUOTE(JSON_EXTRACT(`data`, '$.\"name\"')) AS `hero_name`", got)

	got, err = parseSelectField("meta.tag AS tag", 2)
	require.NoError(t, err)
	assert.Equal(t, "JSON_UNQUOTE(JSON_EXTRACT(`data`, '$.\"meta\".\"tag\"')) AS `tag`", got)

	badExprs := []string{"", "id; DROP TABLE hero", "name as a; --", "a as b as c"}
	for _, expr := range badExprs {
		_, err = parseSelectField(expr, 0)
		require.Error(t, err, "expected invalid select expr: %q", expr)
	}
}

func TestAdvancedQueryDoesNotPanic(t *testing.T) {
	db, _ := newMockDB(t)
	factory := newTestHeroFactory("hero")

	aq := db.AdvancedQuery(factory)
	require.NotNil(t, aq)
	res, err := aq.Sum("score").Min("score").Max("score").Avg("score").CountAll("id").CountUnique("name").GroupBy("name", entity.TimePeriodCode(0)).Compute(context.Background())
	assert.Nil(t, res)
	require.Error(t, err)
	assert.Equal(t, database.NOT_IMPLEMENTED, err.Error())
}

func TestQueryHelperMySQLSyntaxAndFixes(t *testing.T) {
	db, _ := newMockDB(t)
	factory := newTestHeroFactory("hero")

	// Range works without MatchAny and does not mutate s.allFilters on repeated calls.
	q := db.Query(factory).(*mSqlDatabaseQuery)
	q.Range("createdOn", entity.Timestamp(100), entity.Timestamp(200))
	where1, args1, err := q.buildCriteria()
	require.NoError(t, err)
	assert.Contains(t, where1, "CAST(JSON_UNQUOTE(JSON_EXTRACT(`data`, '$.\"createdOn\"')) AS SIGNED) BETWEEN ? AND ?")
	assert.Len(t, args1, 2)
	assert.Empty(t, q.allFilters)

	where2, args2, err := q.buildCriteria()
	require.NoError(t, err)
	assert.Equal(t, where1, where2)
	assert.Equal(t, args1, args2)

	// buildFilterIn / NotIn flatten slices, handle nil safely, and emit MySQL IN (?, ...).
	inPart, inArgs := q.buildFilterIn("`id`", database.F("id").In(nil, []string{"a", "b"}))
	assert.Equal(t, "(`id` IN (?, ?, ?))", inPart)
	assert.Equal(t, []any{nil, "a", "b"}, inArgs)

	notInPart, notInArgs := q.buildFilterNotIn("`id`", database.F("id").NotIn(nil, []int{1, 2}))
	assert.Equal(t, "(`id` NOT IN (?, ?, ?))", notInPart)
	assert.Equal(t, []any{nil, 1, 2}, notInArgs)

	// Contains uses MySQL JSON_CONTAINS.
	cPart, cArgs, err := q.buildFilter(database.F("tags").Contains("vip"))
	require.NoError(t, err)
	assert.Equal(t, "JSON_CONTAINS(JSON_EXTRACT(`data`, '$.\"tags\"'), CAST(? AS JSON))", cPart)
	assert.Equal(t, []any{`"vip"`}, cArgs)

	// FindSingle does not mutate s.limit.
	q.Limit(25)
	sqlStmt, _, err := q.buildStatementWithLimit(1)
	require.NoError(t, err)
	assert.Contains(t, sqlStmt, "LIMIT 1")
	assert.Equal(t, 25, q.limit)
}

func TestQueryExecutionErrorPropagationAndSetFields(t *testing.T) {
	db, state := newMockDB(t)
	ctx := context.Background()
	factory := newTestHeroFactory("hero")

	qryErr := errors.New("query failed")
	state.qryHandler = func(string, []driver.NamedValue) (driver.Rows, error) {
		return nil, qryErr
	}

	_, _, err := db.Query(factory).Find(ctx)
	require.ErrorIs(t, err, qryErr)

	_, err = db.Query(factory).Select(ctx, "id")
	require.ErrorIs(t, err, qryErr)

	_, err = db.Query(factory).Count(ctx)
	require.ErrorIs(t, err, qryErr)

	_, err = db.Query(factory).Aggregation(ctx, "score", database.SUM)
	require.ErrorIs(t, err, qryErr)

	_, err = db.Query(factory).FindSingle(ctx)
	require.ErrorIs(t, err, qryErr)

	_, err = db.Query(factory).GetMap(ctx)
	require.ErrorIs(t, err, qryErr)

	_, err = db.Query(factory).GetIDs(ctx)
	require.ErrorIs(t, err, qryErr)

	execErr := errors.New("exec failed")
	state.execHandler = func(string, []driver.NamedValue, bool) (driver.Result, error) {
		return nil, execErr
	}
	_, err = db.Query(factory).Delete(ctx)
	require.ErrorIs(t, err, execErr)

	// SetFields uses deterministic JSON_SET pairs, spreads WHERE args, and returns exec errors.
	_, err = db.Query(factory).Filter(database.F("id").Eq("h1")).SetFields(ctx, map[string]any{"a": 1, "b": 2})
	require.ErrorIs(t, err, execErr)
	last := state.execs[len(state.execs)-1]
	assert.Equal(t, "UPDATE `hero` SET `data` = JSON_SET(`data`, '$.\"a\"', CAST(? AS JSON), '$.\"b\"', CAST(? AS JSON)) WHERE (`id` = ?)", last.query)
	require.Len(t, last.args, 3)
	assert.Equal(t, "1", last.args[0].Value)
	assert.Equal(t, "2", last.args[1].Value)
	assert.Equal(t, "h1", last.args[2].Value)

	// Unmarshal errors in Find and GetMap are returned.
	state.qryHandler = func(string, []driver.NamedValue) (driver.Rows, error) {
		return &mockRows{
			state: state,
			cols:  []string{"id", "data"},
			data:  [][]driver.Value{{"h1", "{not-json"}},
		}, nil
	}
	_, _, err = db.Query(factory).Find(ctx)
	require.Error(t, err)
	_, err = db.Query(factory).GetMap(ctx)
	require.Error(t, err)

	// Invalid field identifiers rejected.
	_, err = db.Query(factory).Sort(`id; DROP TABLE hero`).GetIDs(ctx)
	require.Error(t, err)
	_, _, err = db.Query(factory).GroupCount(ctx, `bad field`)
	require.Error(t, err)
}

// endregion
