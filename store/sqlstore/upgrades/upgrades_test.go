// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package upgrades

import (
	"bufio"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"go.mau.fi/util/dbutil"
)

var upgradeVersionPattern = regexp.MustCompile(`^-- (?:v(\d+) -> )?v(\d+)`)

func TestUpgradeSourcesHaveUniqueStartingVersions(t *testing.T) {
	entries, err := fs.ReadDir(upgrades, ".")
	if err != nil {
		t.Fatal(err)
	}
	versions := make(map[int]string)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			continue
		}
		file, err := upgrades.Open(entry.Name())
		if err != nil {
			t.Fatal(err)
		}
		scanner := bufio.NewScanner(file)
		if !scanner.Scan() {
			_ = file.Close()
			t.Fatalf("%s has no upgrade header", entry.Name())
		}
		_ = file.Close()
		matches := upgradeVersionPattern.FindStringSubmatch(scanner.Text())
		if matches == nil {
			t.Fatalf("%s has an invalid upgrade header", entry.Name())
		}
		to, err := strconv.Atoi(matches[2])
		if err != nil {
			t.Fatal(err)
		}
		from := to - 1
		if matches[1] != "" {
			from, err = strconv.Atoi(matches[1])
			if err != nil {
				t.Fatal(err)
			}
		}
		if previous, exists := versions[from]; exists {
			t.Fatalf("%s and %s both register an upgrade starting at v%d", previous, entry.Name(), from)
		}
		versions[from] = entry.Name()
	}
}

type upgradeTestState struct {
	executed        []string
	version         int64
	compatVersion   int64
	existingColumns map[string]bool
	columnCheckErr  error
}

type upgradeTestConnector struct{ state *upgradeTestState }

func (c *upgradeTestConnector) Connect(context.Context) (driver.Conn, error) {
	return &upgradeTestConn{state: c.state}, nil
}

func (*upgradeTestConnector) Driver() driver.Driver { return upgradeTestDriver{} }

type upgradeTestDriver struct{}

func (upgradeTestDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("use connector")
}

type upgradeTestConn struct{ state *upgradeTestState }

func (*upgradeTestConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}

func (*upgradeTestConn) Close() error { return nil }

func (c *upgradeTestConn) Begin() (driver.Tx, error) { return &upgradeTestTx{}, nil }

func (c *upgradeTestConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return &upgradeTestTx{}, nil
}

func (c *upgradeTestConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	switch {
	case strings.Contains(query, "information_schema.columns"):
		if len(args) != 2 || args[0].Value != "whatsmeow_version" || args[1].Value != "compat" {
			return nil, fmt.Errorf("unexpected information_schema.columns query args: %+v", args)
		}
		return &upgradeTestRows{columns: []string{"exists"}, values: []driver.Value{true}}, nil
	case strings.Contains(query, "pragma_table_info"):
		if len(args) != 2 {
			return nil, fmt.Errorf("unexpected pragma_table_info argument count: %d", len(args))
		}
		table, _ := args[0].Value.(string)
		column, _ := args[1].Value.(string)
		if table == "whatsmeow_version" && column == "compat" {
			return &upgradeTestRows{columns: []string{"exists"}, values: []driver.Value{true}}, nil
		}
		if c.state.columnCheckErr != nil {
			return nil, c.state.columnCheckErr
		}
		exists := c.state.existingColumns[table+"."+column]
		return &upgradeTestRows{columns: []string{"exists"}, values: []driver.Value{exists}}, nil
	case strings.HasPrefix(query, "SELECT version, compat FROM whatsmeow_version"):
		return &upgradeTestRows{columns: []string{"version", "compat"}, values: []driver.Value{c.state.version, c.state.compatVersion}}, nil
	default:
		return nil, fmt.Errorf("unexpected query: %s", query)
	}
}

func (c *upgradeTestConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.executed = append(c.state.executed, query)
	if strings.HasPrefix(query, "INSERT INTO whatsmeow_version") {
		if len(args) != 2 {
			return nil, fmt.Errorf("unexpected version argument count: %d", len(args))
		}
		c.state.version = args[0].Value.(int64)
		c.state.compatVersion = args[1].Value.(int64)
	}
	return driver.RowsAffected(1), nil
}

type upgradeTestTx struct{}

func (*upgradeTestTx) Commit() error   { return nil }
func (*upgradeTestTx) Rollback() error { return nil }

type upgradeTestRows struct {
	columns []string
	values  []driver.Value
	read    bool
}

func (r *upgradeTestRows) Columns() []string { return r.columns }
func (*upgradeTestRows) Close() error        { return nil }
func (r *upgradeTestRows) Next(values []driver.Value) error {
	if r.read {
		return io.EOF
	}
	r.read = true
	copy(values, r.values)
	return nil
}

func TestUpgradeFromCurrentDevSchemaAddsUsername(t *testing.T) {
	state := &upgradeTestState{version: 17, compatVersion: 8}
	rawDB := sql.OpenDB(&upgradeTestConnector{state: state})
	t.Cleanup(func() { _ = rawDB.Close() })
	db, err := dbutil.NewWithDB(rawDB, "postgres")
	if err != nil {
		t.Fatal(err)
	}
	db.VersionTable = "whatsmeow_version"
	db.UpgradeTable = Table
	if err = db.Upgrade(context.Background()); err != nil {
		t.Fatal(err)
	}
	if state.version != 22 || state.compatVersion != 8 {
		t.Fatalf("schema version = %d/%d, want 22/8", state.version, state.compatVersion)
	}
	want := "ALTER TABLE whatsmeow_contacts ADD COLUMN username TEXT;"
	for _, query := range state.executed {
		if strings.Contains(query, want) {
			return
		}
	}
	t.Fatalf("username migration was not executed: %q", state.executed)
}

func TestUpgradeFromPublishedSchemaAddsWASARootSecret(t *testing.T) {
	state := &upgradeTestState{version: 18, compatVersion: 8}
	rawDB := sql.OpenDB(&upgradeTestConnector{state: state})
	t.Cleanup(func() { _ = rawDB.Close() })
	db, err := dbutil.NewWithDB(rawDB, "postgres")
	if err != nil {
		t.Fatal(err)
	}
	db.VersionTable = "whatsmeow_version"
	db.UpgradeTable = Table
	if err = db.Upgrade(t.Context()); err != nil {
		t.Fatal(err)
	}
	if state.version != 22 || state.compatVersion != 8 {
		t.Fatalf("schema version = %d/%d, want 22/8", state.version, state.compatVersion)
	}
	for _, query := range state.executed {
		if strings.Contains(query, "ALTER TABLE whatsmeow_chat_settings ADD COLUMN IF NOT EXISTS wasa_root_secret_id TEXT NOT NULL DEFAULT '';") {
			return
		}
	}
	t.Fatalf("WASA migration was not executed: %q", state.executed)
}

func TestUpgradeFromV19AddsHostedAccountFlag(t *testing.T) {
	state := &upgradeTestState{version: 19, compatVersion: 8}
	rawDB := sql.OpenDB(&upgradeTestConnector{state: state})
	t.Cleanup(func() { _ = rawDB.Close() })
	db, err := dbutil.NewWithDB(rawDB, "postgres")
	if err != nil {
		t.Fatal(err)
	}
	db.VersionTable = "whatsmeow_version"
	db.UpgradeTable = Table
	if err = db.Upgrade(t.Context()); err != nil {
		t.Fatal(err)
	}
	if state.version != 22 || state.compatVersion != 8 {
		t.Fatalf("schema version = %d/%d, want 22/8", state.version, state.compatVersion)
	}
	for _, query := range state.executed {
		if strings.Contains(query, "ALTER TABLE whatsmeow_device ADD COLUMN IF NOT EXISTS is_hosted BOOLEAN NOT NULL DEFAULT false;") {
			return
		}
	}
	t.Fatalf("hosted account migration was not executed: %q", state.executed)
}

func TestUpgradeFromV20AddsPublicationMetadata(t *testing.T) {
	state := &upgradeTestState{version: 20, compatVersion: 8}
	rawDB := sql.OpenDB(&upgradeTestConnector{state: state})
	t.Cleanup(func() { _ = rawDB.Close() })
	db, err := dbutil.NewWithDB(rawDB, "postgres")
	if err != nil {
		t.Fatal(err)
	}
	db.VersionTable = "whatsmeow_version"
	db.UpgradeTable = Table
	if err = db.Upgrade(t.Context()); err != nil {
		t.Fatal(err)
	}
	if state.version != 22 || state.compatVersion != 8 {
		t.Fatalf("schema version = %d/%d, want 22/8", state.version, state.compatVersion)
	}
	for _, query := range state.executed {
		if strings.Contains(query, "ALTER TABLE whatsmeow_event_buffer ADD COLUMN IF NOT EXISTS group_status BOOLEAN;") {
			return
		}
	}
	t.Fatalf("publication migration was not executed: %q", state.executed)
}

func TestUpgradeFromV21AddsKyberPreKeys(t *testing.T) {
	state := &upgradeTestState{version: 21, compatVersion: 8}
	rawDB := sql.OpenDB(&upgradeTestConnector{state: state})
	t.Cleanup(func() { _ = rawDB.Close() })
	db, err := dbutil.NewWithDB(rawDB, "postgres")
	if err != nil {
		t.Fatal(err)
	}
	db.VersionTable = "whatsmeow_version"
	db.UpgradeTable = Table
	if err = db.Upgrade(t.Context()); err != nil {
		t.Fatal(err)
	}
	if state.version != 22 || state.compatVersion != 8 {
		t.Fatalf("schema version = %d/%d, want 22/8", state.version, state.compatVersion)
	}
	var keys, kyberState bool
	for _, query := range state.executed {
		keys = keys || strings.Contains(query, "CREATE TABLE IF NOT EXISTS whatsmeow_kyber_pre_keys")
		kyberState = kyberState || strings.Contains(query, "CREATE TABLE IF NOT EXISTS whatsmeow_kyber_state")
	}
	if !keys || !kyberState {
		t.Fatalf("kyber migration was not executed: %q", state.executed)
	}
}

func TestSQLiteDialectGuardsColumnsV19ToV21(t *testing.T) {
	wantQueries := []string{
		"ALTER TABLE whatsmeow_chat_settings ADD COLUMN wasa_root_secret_id TEXT NOT NULL DEFAULT '';",
		"ALTER TABLE whatsmeow_device ADD COLUMN is_hosted BOOLEAN NOT NULL DEFAULT false;",
		"ALTER TABLE whatsmeow_event_buffer ADD COLUMN group_status BOOLEAN;",
	}

	t.Run("columns absent", func(t *testing.T) {
		state := &upgradeTestState{version: 18, compatVersion: 8}
		rawDB := sql.OpenDB(&upgradeTestConnector{state: state})
		t.Cleanup(func() { _ = rawDB.Close() })
		db, err := dbutil.NewWithDB(rawDB, "sqlite3")
		if err != nil {
			t.Fatal(err)
		}
		db.VersionTable = "whatsmeow_version"
		db.UpgradeTable = Table
		if err = db.Upgrade(t.Context()); err != nil {
			t.Fatal(err)
		}
		if state.version != 22 || state.compatVersion != 8 {
			t.Fatalf("schema version = %d/%d, want 22/8", state.version, state.compatVersion)
		}
		for _, want := range wantQueries {
			found := false
			for _, query := range state.executed {
				if query == want {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("expected query %q in %q", want, state.executed)
			}
		}
	})

	t.Run("columns present", func(t *testing.T) {
		state := &upgradeTestState{
			version:       18,
			compatVersion: 8,
			existingColumns: map[string]bool{
				"whatsmeow_chat_settings.wasa_root_secret_id": true,
				"whatsmeow_device.is_hosted":                  true,
				"whatsmeow_event_buffer.group_status":         true,
			},
		}
		rawDB := sql.OpenDB(&upgradeTestConnector{state: state})
		t.Cleanup(func() { _ = rawDB.Close() })
		db, err := dbutil.NewWithDB(rawDB, "sqlite3")
		if err != nil {
			t.Fatal(err)
		}
		db.VersionTable = "whatsmeow_version"
		db.UpgradeTable = Table
		if err = db.Upgrade(t.Context()); err != nil {
			t.Fatal(err)
		}
		if state.version != 22 || state.compatVersion != 8 {
			t.Fatalf("schema version = %d/%d, want 22/8", state.version, state.compatVersion)
		}
		for _, query := range state.executed {
			if strings.HasPrefix(query, "ALTER TABLE ") {
				t.Fatalf("unexpected ALTER TABLE when columns already exist: %q", query)
			}
		}
	})

	t.Run("column check error stops upgrade", func(t *testing.T) {
		wantErr := errors.New("pragma failed")
		state := &upgradeTestState{
			version:        18,
			compatVersion:  8,
			columnCheckErr: wantErr,
		}
		rawDB := sql.OpenDB(&upgradeTestConnector{state: state})
		t.Cleanup(func() { _ = rawDB.Close() })
		db, err := dbutil.NewWithDB(rawDB, "sqlite3")
		if err != nil {
			t.Fatal(err)
		}
		db.VersionTable = "whatsmeow_version"
		db.UpgradeTable = Table
		err = db.Upgrade(t.Context())
		if !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
		if state.version != 18 {
			t.Fatalf("schema version = %d, want 18", state.version)
		}
	})
}
