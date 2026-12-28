package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/logger"
	"github.com/go-yaaf/yaaf-common/messaging"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

// region Configuration helpers ----------------------------------------------------------------------------------------

const (
	maxSSHKeyFileSize = 1 << 20 // 1 MiB limit for SSH private key files
	defaultSSHTimeout = 15 * time.Second
	maxIdentifierLen  = 128
)

// SSHConfig holds the SSH bastion/tunnel configuration.
type SSHConfig struct {
	Username              string
	Password              string
	Host                  string
	Port                  int
	KeyFile               string
	KnownHostsFile        string
	HostKeyCallback       ssh.HostKeyCallback
	InsecureIgnoreHostKey bool
}

// DBConfig holds the MySQL database connection configuration.
type DBConfig struct {
	Username string
	Password string
	Host     string
	Port     int
	DBName   string
	AppName  string
	Driver   string
}

// ConnectionString returns a properly formatted MySQL DSN connection string using go-sql-driver/mysql.
func (c *DBConfig) ConnectionString() string {
	return formatDSN(c, net.JoinHostPort(c.Host, strconv.Itoa(c.Port)))
}

func formatDSN(dbCfg *DBConfig, addr string) string {
	cfg := mysqldriver.NewConfig()
	cfg.User = dbCfg.Username
	cfg.Passwd = dbCfg.Password
	cfg.Net = "tcp"
	cfg.Addr = addr
	cfg.DBName = dbCfg.DBName
	cfg.ParseTime = true
	cfg.ClientFoundRows = true
	return cfg.FormatDSN()
}

//endregion

// region Database store definitions -----------------------------------------------------------------------------------

// MySqlDatabase implements database.IDatabase and database.IDatastore backed by a MySQL 8+ connection.
type MySqlDatabase struct {
	pgDb   *sql.DB               // The sql connection
	bus    messaging.IMessageBus // Message bus for change notifications
	uri    string                // DB connection URI
	ssh    *ssh.Client           // SSH client (in case of connection over SSH)
	tunnel net.Listener          // SSH tunnel (in case of connection over SSH)
}

var (
	_ database.IDatabase      = (*MySqlDatabase)(nil)
	_ database.IDatastore     = (*MySqlDatabase)(nil)
	_ database.IQuery         = (*mSqlDatabaseQuery)(nil)
	_ database.IAdvancedQuery = (*unsupportedAdvancedQuery)(nil)
)

func ensureContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// validateIdentifier ensures SQL identifiers (table names, shard keys, JSON field names, aliases)
// contain only safe ASCII characters to prevent SQL injection.
func validateIdentifier(name string) error {
	if name == "" {
		return fmt.Errorf("identifier must not be empty")
	}
	if len(name) > maxIdentifierLen {
		return fmt.Errorf("identifier exceeds maximum length of %d", maxIdentifierLen)
	}
	if name[0] == '.' || name[len(name)-1] == '.' || strings.Contains(name, "..") {
		return fmt.Errorf("invalid identifier %q: malformed dot notation", name)
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlphaNum && c != '_' && c != '.' && c != '-' {
			return fmt.Errorf("invalid identifier %q: contains disallowed character %q", name, c)
		}
	}
	return nil
}

// jsonPath converts a validated dot-delimited field name into a MySQL JSON path ($."a"."b").
func jsonPath(field string) string {
	segments := strings.Split(field, ".")
	var b strings.Builder
	b.WriteByte('$')
	for _, seg := range segments {
		b.WriteString(`."`)
		b.WriteString(seg)
		b.WriteByte('"')
	}
	return b.String()
}

// sqlPlaceholders returns n comma-separated '?' placeholders.
func sqlPlaceholders(n int) string {
	if n <= 0 {
		return ""
	}
	if n == 1 {
		return "?"
	}
	return strings.Repeat("?, ", n-1) + "?"
}

func stringsToAny(in []string) []any {
	out := make([]any, len(in))
	for i, s := range in {
		out[i] = s
	}
	return out
}

const (
	sqlInsert      = "INSERT INTO `%s` (`id`, `data`) VALUES (?, ?)"
	sqlUpdate      = "UPDATE `%s` SET `data` = ? WHERE `id` = ?"
	sqlUpsert      = "INSERT INTO `%s` (`id`, `data`) VALUES (?, ?) ON DUPLICATE KEY UPDATE `data` = ?"
	sqlDelete      = "DELETE FROM `%s` WHERE `id` = ?"
	ddlDropTable   = "DROP TABLE IF EXISTS `%s`"
	ddlCreateTable = "CREATE TABLE IF NOT EXISTS `%s` (`id` VARCHAR(255) NOT NULL PRIMARY KEY, `data` JSON NOT NULL)"
	ddlCreateIndex = "CREATE INDEX `%s_%s_idx` ON `%s` ((CAST(JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) AS CHAR(255))))"
	ddlPurgeTable  = "TRUNCATE TABLE `%s`"
)

// endregion

// region Factory method for Database store ----------------------------------------------------------------------------

// NewMySqlStore creates a new database.IDatastore connected using the provided URI.
//
// URI format: mysql://user:password@host:port/database_name?application_name
func NewMySqlStore(URI string) (database.IDatastore, error) {
	db, sshCli, tunnel, err := openConnection(URI)
	if err != nil {
		return nil, err
	}
	return &MySqlDatabase{
		pgDb:   db,
		uri:    URI,
		ssh:    sshCli,
		tunnel: tunnel,
	}, nil
}

// NewMySqlDatabase creates a new database.IDatabase connected using the provided URI.
//
// URI format: mysql://user:password@host:port/database_name?application_name
func NewMySqlDatabase(URI string) (database.IDatabase, error) {
	db, sshCli, tunnel, err := openConnection(URI)
	if err != nil {
		return nil, err
	}
	return &MySqlDatabase{
		pgDb:   db,
		uri:    URI,
		ssh:    sshCli,
		tunnel: tunnel,
	}, nil
}

// NewMySqlDatabaseWithMessageBus creates a new database.IDatabase with an injected message bus
// for publishing entity change notifications.
//
// URI format: mysql://user:password@host:port/database_name?application_name
func NewMySqlDatabaseWithMessageBus(URI string, bus messaging.IMessageBus) (database.IDatabase, error) {
	db, sshCli, tunnel, err := openConnection(URI)
	if err != nil {
		return nil, err
	}
	return &MySqlDatabase{
		pgDb:   db,
		uri:    URI,
		ssh:    sshCli,
		tunnel: tunnel,
		bus:    bus,
	}, nil
}

// Ping tests database connectivity, retrying up to retries times (capped at 10)
// with intervalInSeconds delay between attempts (capped at 60).
func (dbs *MySqlDatabase) Ping(ctx context.Context, retries uint, intervalInSeconds uint) error {
	ctx = ensureContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}

	if retries > 10 {
		retries = 10
	}

	if intervalInSeconds > 60 {
		intervalInSeconds = 60
	}

	var lastErr error
	for try := 1; try <= int(retries); try++ {
		lastErr = dbs.pgDb.PingContext(ctx)
		if lastErr == nil {
			return nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}

		logger.Debug("ping to database failed try %d of %d", try, retries)

		if try < int(retries) {
			duration := time.Second * time.Duration(intervalInSeconds)
			timer := time.NewTimer(duration)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	if lastErr != nil {
		return fmt.Errorf("could not establish database connection: %w", lastErr)
	}
	return fmt.Errorf("could not establish database connection")
}

// Close releases the database connection pool and any underlying SSH tunnel and client resources.
func (dbs *MySqlDatabase) Close() error {
	var errs []error

	if dbs.tunnel != nil {
		if err := dbs.tunnel.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if dbs.ssh != nil {
		if err := dbs.ssh.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if dbs.pgDb != nil {
		if err := dbs.pgDb.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// CloneDatabase returns a new database.IDatabase instance connected with the same URI and message bus.
func (dbs *MySqlDatabase) CloneDatabase() (database.IDatabase, error) {
	return NewMySqlDatabaseWithMessageBus(dbs.uri, dbs.bus)
}

// CloneDatastore returns a new database.IDatastore instance connected with the same URI.
func (dbs *MySqlDatabase) CloneDatastore() (database.IDatastore, error) {
	return NewMySqlStore(dbs.uri)
}

// tableName resolves a table name template using optional shard keys and current year/month placeholders.
func tableName(table string, keys ...string) string {
	if len(keys) == 0 || !strings.Contains(table, "{{") {
		return table
	}

	tblName := strings.ReplaceAll(table, "{{accountId}}", "{{0}}")
	for idx, key := range keys {
		placeHolder := fmt.Sprintf("{{%d}}", idx)
		tblName = strings.ReplaceAll(tblName, placeHolder, key)
	}

	now := time.Now()
	tblName = strings.ReplaceAll(tblName, "{{year}}", now.Format("2006"))
	tblName = strings.ReplaceAll(tblName, "{{month}}", now.Format("01"))

	return tblName
}

//endregion

// region Connectivity Methods -----------------------------------------------------------------------------------------

// parseConnectionString parses a mysql:// URI into DBConfig and optional SSHConfig.
// Error messages redact credentials so passwords are never leaked in logs.
func parseConnectionString(dbUri string) (*DBConfig, *SSHConfig, error) {
	uri, err := url.Parse(strings.TrimSpace(dbUri))
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) && urlErr.Err != nil {
			return nil, nil, fmt.Errorf("URI parsing failed: %w", urlErr.Err)
		}
		return nil, nil, fmt.Errorf("URI parsing failed")
	}

	dbCfg := &DBConfig{}
	if uri.User != nil {
		dbCfg.Username = uri.User.Username()
		dbCfg.Password, _ = uri.User.Password()
	}
	dbCfg.Driver = strings.ToLower(uri.Scheme)
	if dbCfg.Driver != "mysql" {
		return nil, nil, fmt.Errorf("scheme for mysql database must be: mysql")
	}

	dbCfg.DBName = strings.TrimPrefix(uri.Path, "/")
	host, portStr, er := net.SplitHostPort(uri.Host)
	if er != nil {
		return nil, nil, fmt.Errorf("URI %s host:port parsing failed: %w", uri.Redacted(), er)
	}
	port, er := strconv.Atoi(portStr)
	if er != nil || port < 1 || port > 65535 {
		return nil, nil, fmt.Errorf("URI %s has invalid port %q", uri.Redacted(), portStr)
	}
	dbCfg.Host = host
	dbCfg.Port = port

	params := uri.Query()
	if appName := params.Get("application_name"); appName != "" {
		dbCfg.AppName = appName
	} else if appName := params.Get("ApplicationName"); appName != "" {
		dbCfg.AppName = appName
	} else if len(os.Args) > 0 {
		dbCfg.AppName = filepath.Base(os.Args[0])
	}

	sshHost := params.Get("ssh_host")
	if sshHost == "" {
		return dbCfg, nil, nil
	}

	sshCfg := &SSHConfig{
		Host:           sshHost,
		Port:           22,
		Username:       params.Get("ssh_user"),
		Password:       params.Get("ssh_pwd"),
		KeyFile:        params.Get("ssh_key_file"),
		KnownHostsFile: params.Get("ssh_known_hosts"),
	}
	if sshPortStr := params.Get("ssh_port"); sshPortStr != "" {
		sshPort, er := strconv.Atoi(sshPortStr)
		if er != nil || sshPort < 1 || sshPort > 65535 {
			return nil, nil, fmt.Errorf("invalid ssh_port %q", sshPortStr)
		}
		sshCfg.Port = sshPort
	}
	if insecureStr := params.Get("ssh_insecure_ignore_host_key"); insecureStr != "" {
		insecure, er := strconv.ParseBool(insecureStr)
		if er != nil {
			return nil, nil, fmt.Errorf("invalid ssh_insecure_ignore_host_key %q: %w", insecureStr, er)
		}
		sshCfg.InsecureIgnoreHostKey = insecure
	}
	return dbCfg, sshCfg, nil
}

// resolveHostKeyCallback returns the SSH host key verification callback.
// Verification is enforced via known_hosts unless a custom callback or explicit insecure opt-in is configured.
func resolveHostKeyCallback(config *SSHConfig) (ssh.HostKeyCallback, error) {
	if config.HostKeyCallback != nil {
		return config.HostKeyCallback, nil
	}
	if config.InsecureIgnoreHostKey {
		logger.Warn("SSH host key verification is disabled; connection is vulnerable to MITM attacks")
		return ssh.InsecureIgnoreHostKey(), nil
	}

	knownHostsPath := config.KnownHostsFile
	if knownHostsPath == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, fmt.Errorf("failed to resolve home directory for ssh known_hosts: %w", err)
		}
		knownHostsPath = filepath.Join(home, ".ssh", "known_hosts")
	}
	callback, err := knownhosts.New(knownHostsPath)
	if err != nil {
		return nil, fmt.Errorf("failed to load ssh known_hosts from %q: %w", knownHostsPath, err)
	}
	return callback, nil
}

// openConnection opens a database connection, optionally over an SSH tunnel.
func openConnection(URI string) (*sql.DB, *ssh.Client, net.Listener, error) {
	dbCfg, sshCfg, err := parseConnectionString(URI)
	if err != nil {
		return nil, nil, nil, err
	}
	if sshCfg != nil {
		return openConnectionOverSSH(dbCfg, sshCfg)
	}

	cli, er := sql.Open(dbCfg.Driver, dbCfg.ConnectionString())
	if er != nil {
		return nil, nil, nil, er
	}

	if er = cli.Ping(); er != nil {
		_ = cli.Close()
		return nil, nil, nil, er
	}
	return cli, nil, nil, nil
}

func openConnectionOverSSH(dbCfg *DBConfig, sshCfg *SSHConfig) (*sql.DB, *ssh.Client, net.Listener, error) {
	sshClient, err := connectSSH(sshCfg)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to establish SSH connection: %w", err)
	}

	tunnel, err := createSSHTunnel(sshClient, dbCfg)
	if err != nil {
		_ = sshClient.Close()
		return nil, nil, nil, fmt.Errorf("failed to create SSH tunnel: %w", err)
	}

	dsn := formatDSN(dbCfg, tunnel.Addr().String())
	dbs, er := sql.Open(dbCfg.Driver, dsn)
	if er != nil {
		_ = tunnel.Close()
		_ = sshClient.Close()
		return nil, nil, nil, fmt.Errorf("failed to connect to MySQL: %w", er)
	}
	return dbs, sshClient, tunnel, nil
}

// connectSSH establishes an SSH client connection with host key verification.
func connectSSH(config *SSHConfig) (*ssh.Client, error) {
	var auth []ssh.AuthMethod
	if config.Password != "" {
		auth = append(auth, ssh.Password(config.Password))
	} else {
		if config.KeyFile == "" {
			return nil, fmt.Errorf("ssh key file path is empty and no password was provided")
		}
		file, err := os.Open(config.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to open private key: %w", err)
		}
		defer func() { _ = file.Close() }()

		key, err := io.ReadAll(io.LimitReader(file, maxSSHKeyFileSize+1))
		if err != nil {
			return nil, fmt.Errorf("failed to read private key: %w", err)
		}
		if len(key) > maxSSHKeyFileSize {
			return nil, fmt.Errorf("private key file exceeds maximum allowed size of %d bytes", maxSSHKeyFileSize)
		}

		signer, err := ssh.ParsePrivateKey(key)
		if err != nil {
			return nil, fmt.Errorf("failed to parse private key: %w", err)
		}

		auth = append(auth, ssh.PublicKeys(signer))
	}

	hostKeyCallback, err := resolveHostKeyCallback(config)
	if err != nil {
		return nil, err
	}

	clientConfig := &ssh.ClientConfig{
		User:            config.Username,
		Auth:            auth,
		HostKeyCallback: hostKeyCallback,
		Timeout:         defaultSSHTimeout,
	}

	address := net.JoinHostPort(config.Host, strconv.Itoa(config.Port))
	return ssh.Dial("tcp", address, clientConfig)
}

// createSSHTunnel creates a local TCP listener that forwards connections over the SSH client.
func createSSHTunnel(client *ssh.Client, dbConfig *DBConfig) (net.Listener, error) {
	remoteEndpoint := net.JoinHostPort(dbConfig.Host, strconv.Itoa(dbConfig.Port))

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("failed to create local listener: %w", err)
	}

	go func() {
		for {
			localConn, acceptErr := listener.Accept()
			if acceptErr != nil {
				if errors.Is(acceptErr, net.ErrClosed) {
					return
				}
				logger.Warn("failed to accept local tunnel connection: %s", acceptErr.Error())
				return
			}

			remoteConn, dialErr := client.Dial("tcp", remoteEndpoint)
			if dialErr != nil {
				_ = localConn.Close()
				logger.Warn("failed to connect to remote endpoint: %s", dialErr.Error())
				continue
			}

			go copyConn(localConn, remoteConn)
		}
	}()

	return listener, nil
}

// copyConn bidirectionally copies data between src and dst and waits for both directions to finish.
func copyConn(src, dst net.Conn) {
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		defer func() { _ = dst.Close() }()
		_, _ = io.Copy(dst, src)
	}()

	go func() {
		defer wg.Done()
		defer func() { _ = src.Close() }()
		_, _ = io.Copy(src, dst)
	}()

	wg.Wait()
}

//endregion
