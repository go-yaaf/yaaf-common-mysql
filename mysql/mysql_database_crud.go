package mysql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
	"github.com/go-yaaf/yaaf-common/logger"
	"github.com/go-yaaf/yaaf-common/messaging"
)

const mysqlErrDupKeyName uint16 = 1061

var tmpTableSeq atomic.Uint64

// region Database basic CRUD methods ----------------------------------------------------------------------------------

// Get retrieves a single entity by ID.
func (dbs *MySqlDatabase) Get(ctx context.Context, factory entity.EntityFactory, entityID string, keys ...string) (entity.Entity, error) {
	ctx = ensureContext(ctx)

	if entityID == "" {
		return nil, fmt.Errorf("empty entity id passed to Get operation")
	}

	result := factory()
	tblName := tableName(result.TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return nil, err
	}

	sqlStmt := fmt.Sprintf("SELECT `id`, `data` FROM `%s` WHERE `id` = ?", tblName)
	rows, err := dbs.pgDb.QueryContext(ctx, sqlStmt, entityID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	if !rows.Next() {
		if err = rows.Err(); err != nil {
			return nil, fmt.Errorf("error iterating rows for id %s: %w", entityID, err)
		}
		return nil, fmt.Errorf("no row fetched for id: %s", entityID)
	}

	var jsonDoc entity.JsonDoc
	if err = rows.Scan(&jsonDoc.Id, &jsonDoc.Data); err != nil {
		return nil, fmt.Errorf("failed to scan row for id %s: %w", entityID, err)
	}

	if err = entity.Unmarshal([]byte(jsonDoc.Data), &result); err != nil {
		return nil, fmt.Errorf("failed to unmarshal entity %s: %w", entityID, err)
	}

	return result, nil
}

// Exists checks whether an entity exists by ID.
func (dbs *MySqlDatabase) Exists(ctx context.Context, factory entity.EntityFactory, entityID string, keys ...string) (bool, error) {
	ctx = ensureContext(ctx)

	tblName := tableName(factory().TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return false, err
	}

	sqlStmt := fmt.Sprintf("SELECT `id` FROM `%s` WHERE `id` = ?", tblName)
	rows, err := dbs.pgDb.QueryContext(ctx, sqlStmt, entityID)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()

	exists := rows.Next()
	if err = rows.Err(); err != nil {
		return false, err
	}
	return exists, nil
}

// List retrieves multiple entities by their IDs.
func (dbs *MySqlDatabase) List(ctx context.Context, factory entity.EntityFactory, entityIDs []string, keys ...string) ([]entity.Entity, error) {
	ctx = ensureContext(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	list := make([]entity.Entity, 0, len(entityIDs))
	if len(entityIDs) == 0 {
		return list, nil
	}

	tblName := tableName(factory().TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return nil, err
	}

	sqlStmt := fmt.Sprintf("SELECT `id`, `data` FROM `%s` WHERE `id` IN (%s)", tblName, sqlPlaceholders(len(entityIDs)))
	rows, err := dbs.pgDb.QueryContext(ctx, sqlStmt, stringsToAny(entityIDs)...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var jsonDoc entity.JsonDoc
		if err = rows.Scan(&jsonDoc.Id, &jsonDoc.Data); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		ent := factory()
		if err = entity.Unmarshal([]byte(jsonDoc.Data), &ent); err != nil {
			return nil, fmt.Errorf("failed to unmarshal entity %s: %w", jsonDoc.Id, err)
		}
		list = append(list, ent)
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over rows: %w", err)
	}
	return list, nil
}

// Insert adds a new entity to the database.
func (dbs *MySqlDatabase) Insert(ctx context.Context, ent entity.Entity) (entity.Entity, error) {
	ctx = ensureContext(ctx)

	tblName := tableName(ent.TABLE(), ent.KEY())
	if err := validateIdentifier(tblName); err != nil {
		return nil, err
	}

	data, err := entity.Marshal(ent)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal entity: %w", err)
	}

	sqlStmt := fmt.Sprintf(sqlInsert, tblName)
	result, err := dbs.pgDb.ExecContext(ctx, sqlStmt, ent.ID(), data)
	if err != nil {
		return nil, err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if affected == 0 {
		return nil, fmt.Errorf("no row affected when inserting new entity")
	}

	dbs.publishChange(ctx, entity.AddEntity, ent)
	return ent, nil
}

// Update modifies an existing entity in the database.
func (dbs *MySqlDatabase) Update(ctx context.Context, ent entity.Entity) (entity.Entity, error) {
	ctx = ensureContext(ctx)

	tblName := tableName(ent.TABLE(), ent.KEY())
	if err := validateIdentifier(tblName); err != nil {
		return nil, err
	}

	data, err := entity.Marshal(ent)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal entity: %w", err)
	}

	sqlStmt := fmt.Sprintf(sqlUpdate, tblName)
	result, err := dbs.pgDb.ExecContext(ctx, sqlStmt, data, ent.ID())
	if err != nil {
		return nil, err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if affected == 0 {
		return nil, fmt.Errorf("no row affected when executing update operation")
	}

	dbs.publishChange(ctx, entity.UpdateEntity, ent)
	return ent, nil
}

// Upsert updates an entity if it exists or inserts it otherwise.
func (dbs *MySqlDatabase) Upsert(ctx context.Context, ent entity.Entity) (entity.Entity, error) {
	ctx = ensureContext(ctx)

	tblName := tableName(ent.TABLE(), ent.KEY())
	if err := validateIdentifier(tblName); err != nil {
		return nil, err
	}

	data, err := entity.Marshal(ent)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal entity: %w", err)
	}

	sqlStmt := fmt.Sprintf(sqlUpsert, tblName)
	result, err := dbs.pgDb.ExecContext(ctx, sqlStmt, ent.ID(), data, data)
	if err != nil {
		return nil, err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if affected == 0 {
		return nil, fmt.Errorf("no row affected when executing upsert operation")
	}

	dbs.publishChange(ctx, entity.UpdateEntity, ent)
	return ent, nil
}

// Delete removes an entity by ID.
func (dbs *MySqlDatabase) Delete(ctx context.Context, factory entity.EntityFactory, entityID string, keys ...string) error {
	ctx = ensureContext(ctx)

	ent := factory()
	tblName := tableName(ent.TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return err
	}

	deleted, err := dbs.Get(ctx, factory, entityID, keys...)
	if err != nil {
		return err
	}

	sqlStmt := fmt.Sprintf(sqlDelete, tblName)
	result, err := dbs.pgDb.ExecContext(ctx, sqlStmt, entityID)
	if err != nil {
		return err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return fmt.Errorf("no row affected when executing delete operation")
	}

	dbs.publishChange(ctx, entity.DeleteEntity, deleted)
	return nil
}

//endregion

// region Database bulk CRUD methods -----------------------------------------------------------------------------------

// BulkInsert inserts multiple entities in a single statement (all must belong to the same table).
func (dbs *MySqlDatabase) BulkInsert(ctx context.Context, entities []entity.Entity) (int64, error) {
	ctx = ensureContext(ctx)
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(entities) == 0 {
		return 0, nil
	}

	tblName := tableName(entities[0].TABLE(), entities[0].KEY())
	if err := validateIdentifier(tblName); err != nil {
		return 0, err
	}

	valueStrings := make([]string, 0, len(entities))
	valueArgs := make([]any, 0, len(entities)*2)
	for _, ent := range entities {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		bytes, err := entity.Marshal(ent)
		if err != nil {
			return 0, fmt.Errorf("failed to marshal entity %s: %w", ent.ID(), err)
		}
		valueStrings = append(valueStrings, "(?, ?)")
		valueArgs = append(valueArgs, ent.ID(), string(bytes))
	}

	sqlStmt := fmt.Sprintf("INSERT INTO `%s` (`id`, `data`) VALUES %s", tblName, strings.Join(valueStrings, ","))
	result, err := dbs.pgDb.ExecContext(ctx, sqlStmt, valueArgs...)
	if err != nil {
		return 0, err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	if affected == 0 {
		return affected, fmt.Errorf("no row affected when executing bulk insert operation")
	}

	for _, ent := range entities {
		dbs.publishChange(ctx, entity.AddEntity, ent)
	}
	return affected, nil
}

// BulkUpdate updates multiple entities within a single transaction.
func (dbs *MySqlDatabase) BulkUpdate(ctx context.Context, entities []entity.Entity) (int64, error) {
	ctx = ensureContext(ctx)
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(entities) == 0 {
		return 0, nil
	}

	tx, err := dbs.pgDb.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	for _, ent := range entities {
		if err = ctx.Err(); err != nil {
			return 0, err
		}
		tblName := tableName(ent.TABLE(), ent.KEY())
		if err = validateIdentifier(tblName); err != nil {
			return 0, err
		}
		data, marshalErr := entity.Marshal(ent)
		if marshalErr != nil {
			return 0, fmt.Errorf("failed to marshal entity %s: %w", ent.ID(), marshalErr)
		}
		sqlStmt := fmt.Sprintf(sqlUpdate, tblName)
		if _, err = tx.ExecContext(ctx, sqlStmt, data, ent.ID()); err != nil {
			return 0, err
		}
	}

	if err = tx.Commit(); err != nil {
		return 0, err
	}
	committed = true

	for _, ent := range entities {
		dbs.publishChange(ctx, entity.UpdateEntity, ent)
	}
	return int64(len(entities)), nil
}

// BulkUpsert upserts multiple entities within a single transaction.
func (dbs *MySqlDatabase) BulkUpsert(ctx context.Context, entities []entity.Entity) (int64, error) {
	ctx = ensureContext(ctx)
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(entities) == 0 {
		return 0, nil
	}

	tx, err := dbs.pgDb.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	for _, ent := range entities {
		if err = ctx.Err(); err != nil {
			return 0, err
		}
		tblName := tableName(ent.TABLE(), ent.KEY())
		if err = validateIdentifier(tblName); err != nil {
			return 0, err
		}
		data, marshalErr := entity.Marshal(ent)
		if marshalErr != nil {
			return 0, fmt.Errorf("failed to marshal entity %s: %w", ent.ID(), marshalErr)
		}
		sqlStmt := fmt.Sprintf(sqlUpsert, tblName)
		if _, err = tx.ExecContext(ctx, sqlStmt, ent.ID(), data, data); err != nil {
			return 0, err
		}
	}

	if err = tx.Commit(); err != nil {
		return 0, err
	}
	committed = true

	for _, ent := range entities {
		dbs.publishChange(ctx, entity.UpdateEntity, ent)
	}
	return int64(len(entities)), nil
}

// BulkDelete deletes multiple entities by ID in a single statement.
func (dbs *MySqlDatabase) BulkDelete(ctx context.Context, factory entity.EntityFactory, entityIDs []string, keys ...string) (int64, error) {
	ctx = ensureContext(ctx)
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(entityIDs) == 0 {
		return 0, nil
	}

	ent := factory()
	tblName := tableName(ent.TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return 0, err
	}

	// Fetch entities before deletion for change notifications.
	deleted, err := dbs.List(ctx, factory, entityIDs, keys...)
	if err != nil {
		return 0, err
	}

	sqlStmt := fmt.Sprintf("DELETE FROM `%s` WHERE `id` IN (%s)", tblName, sqlPlaceholders(len(entityIDs)))
	result, err := dbs.pgDb.ExecContext(ctx, sqlStmt, stringsToAny(entityIDs)...)
	if err != nil {
		return 0, err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	if affected == 0 {
		return 0, fmt.Errorf("no row affected when executing delete operation")
	}

	for _, item := range deleted {
		dbs.publishChange(ctx, entity.DeleteEntity, item)
	}
	return affected, nil
}

//endregion

// region Database set field methods -----------------------------------------------------------------------------------

// SetField updates a single field of an entity JSON document.
func (dbs *MySqlDatabase) SetField(ctx context.Context, factory entity.EntityFactory, entityID string, field string, value any, keys ...string) error {
	ctx = ensureContext(ctx)

	tblName := tableName(factory().TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return err
	}
	if err := validateIdentifier(field); err != nil {
		return err
	}

	valJSON, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("failed to marshal field value for %q: %w", field, err)
	}

	sqlStmt := fmt.Sprintf("UPDATE `%s` SET `data` = JSON_SET(`data`, '%s', CAST(? AS JSON)) WHERE `id` = ?", tblName, jsonPath(field))
	if _, err = dbs.pgDb.ExecContext(ctx, sqlStmt, string(valJSON), entityID); err != nil {
		return err
	}

	if updated, fer := dbs.Get(ctx, factory, entityID, keys...); fer == nil {
		dbs.publishChange(ctx, entity.UpdateEntity, updated)
	}
	return nil
}

// SetFields updates multiple fields of an entity JSON document.
func (dbs *MySqlDatabase) SetFields(ctx context.Context, factory entity.EntityFactory, entityID string, fields map[string]any, keys ...string) error {
	ctx = ensureContext(ctx)

	for f, v := range fields {
		if err := dbs.SetField(ctx, factory, entityID, f, v, keys...); err != nil {
			return err
		}
	}
	return nil
}

// BulkSetFields updates a specific field of multiple entities using a session-scoped temporary table.
func (dbs *MySqlDatabase) BulkSetFields(ctx context.Context, factory entity.EntityFactory, field string, values map[string]any, keys ...string) (affected int64, err error) {
	ctx = ensureContext(ctx)
	if err = ctx.Err(); err != nil {
		return 0, err
	}
	if len(values) == 0 {
		return 0, nil
	}

	tblName := tableName(factory().TABLE(), keys...)
	if err = validateIdentifier(tblName); err != nil {
		return 0, err
	}
	if err = validateIdentifier(field); err != nil {
		return 0, err
	}

	// Pin all temporary-table statements to a single MySQL session connection.
	conn, err := dbs.pgDb.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close() }()

	tmpTable := fmt.Sprintf("ch%d_%d", time.Now().UnixNano(), tmpTableSeq.Add(1))
	createTmp := fmt.Sprintf("CREATE TEMPORARY TABLE `%s` (`id` VARCHAR(255) NOT NULL PRIMARY KEY, `val` JSON)", tmpTable)
	if _, err = conn.ExecContext(ctx, createTmp); err != nil {
		return 0, err
	}
	defer func() {
		dropStmt := fmt.Sprintf("DROP TEMPORARY TABLE IF EXISTS `%s`", tmpTable)
		_, _ = conn.ExecContext(context.Background(), dropStmt)
	}()

	valueStrings := make([]string, 0, len(values))
	valueArgs := make([]any, 0, len(values)*2)
	for id, val := range values {
		valJSON, marshalErr := json.Marshal(val)
		if marshalErr != nil {
			return 0, fmt.Errorf("failed to marshal value for id %q: %w", id, marshalErr)
		}
		valueStrings = append(valueStrings, "(?, CAST(? AS JSON))")
		valueArgs = append(valueArgs, id, string(valJSON))
	}
	insertSQL := fmt.Sprintf("INSERT INTO `%s` (`id`, `val`) VALUES %s", tmpTable, strings.Join(valueStrings, ","))
	if _, err = conn.ExecContext(ctx, insertSQL, valueArgs...); err != nil {
		return 0, err
	}

	updateSQL := fmt.Sprintf(
		"UPDATE `%s` t INNER JOIN `%s` tmp ON t.`id` = tmp.`id` SET t.`data` = JSON_SET(t.`data`, '%s', tmp.`val`)",
		tblName, tmpTable, jsonPath(field),
	)
	result, err := conn.ExecContext(ctx, updateSQL)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

//endregion

// region Database Query methods ---------------------------------------------------------------------------------------

// Query returns a new database.IQuery builder for the given entity factory.
func (dbs *MySqlDatabase) Query(factory entity.EntityFactory) database.IQuery {
	return &mSqlDatabaseQuery{
		db:      dbs,
		factory: factory,
	}
}

// AdvancedQuery returns a database.IAdvancedQuery whose analytic Compute method returns database.NOT_IMPLEMENTED.
func (dbs *MySqlDatabase) AdvancedQuery(factory entity.EntityFactory) database.IAdvancedQuery {
	return &unsupportedAdvancedQuery{
		mSqlDatabaseQuery: &mSqlDatabaseQuery{
			db:      dbs,
			factory: factory,
		},
	}
}

//endregion

// region Database DDL methods -----------------------------------------------------------------------------------------

// ExecuteDDL creates tables and functional JSON indexes described by the ddl map (table name -> indexed fields).
func (dbs *MySqlDatabase) ExecuteDDL(ctx context.Context, ddl map[string][]string) error {
	ctx = ensureContext(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	for table, fields := range ddl {
		if err := validateIdentifier(table); err != nil {
			return err
		}
		createTableSQL := fmt.Sprintf(ddlCreateTable, table)
		if _, err := dbs.pgDb.ExecContext(ctx, createTableSQL); err != nil {
			logger.Error("%s error: %s", createTableSQL, err.Error())
			return err
		}
		for _, field := range fields {
			if err := validateIdentifier(field); err != nil {
				return err
			}
			createIndexSQL := fmt.Sprintf(ddlCreateIndex, table, field, table, jsonPath(field))
			if _, err := dbs.pgDb.ExecContext(ctx, createIndexSQL); err != nil {
				var mysqlErr *mysqldriver.MySQLError
				if errors.As(err, &mysqlErr) && mysqlErr.Number == mysqlErrDupKeyName {
					continue
				}
				logger.Error("%s error: %s", createIndexSQL, err.Error())
				return err
			}
		}
	}
	return nil
}

// ExecuteSQL executes a raw SQL command and returns the number of affected rows.
func (dbs *MySqlDatabase) ExecuteSQL(ctx context.Context, query string, args ...any) (int64, error) {
	ctx = ensureContext(ctx)
	result, err := dbs.pgDb.ExecContext(ctx, query, args...)
	if err != nil {
		logger.Error("%s error: %s", query, err.Error())
		return 0, err
	}
	return result.RowsAffected()
}

// ExecuteQuery executes a native SQL query and returns rows as a slice of entity.Json maps.
func (dbs *MySqlDatabase) ExecuteQuery(ctx context.Context, source, query string, args ...any) ([]entity.Json, error) {
	ctx = ensureContext(ctx)

	rows, err := dbs.pgDb.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	columns, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("failed to get column names: %w", err)
	}

	values := make([]any, len(columns))
	valuePtrs := make([]any, len(columns))
	for i := range values {
		valuePtrs[i] = &values[i]
	}

	result := make([]entity.Json, 0)
	for rows.Next() {
		if err = rows.Scan(valuePtrs...); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		entry := make(entity.Json, len(columns))
		for i, col := range columns {
			if _, hasValue := entry[col]; hasValue {
				continue
			}
			switch t := values[i].(type) {
			case []byte:
				entry[col] = string(t)
			default:
				entry[col] = t
			}
		}
		result = append(result, entry)
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over rows: %w", err)
	}

	return result, nil
}

// DropTable drops a table and its indexes.
func (dbs *MySqlDatabase) DropTable(ctx context.Context, table string) error {
	ctx = ensureContext(ctx)
	if err := validateIdentifier(table); err != nil {
		return err
	}
	sqlStmt := fmt.Sprintf(ddlDropTable, table)
	if _, err := dbs.pgDb.ExecContext(ctx, sqlStmt); err != nil {
		logger.Error("%s error: %s", sqlStmt, err.Error())
		return err
	}
	return nil
}

// PurgeTable truncates all content from a table.
func (dbs *MySqlDatabase) PurgeTable(ctx context.Context, table string) error {
	ctx = ensureContext(ctx)
	if err := validateIdentifier(table); err != nil {
		return err
	}
	sqlStmt := fmt.Sprintf(ddlPurgeTable, table)
	if _, err := dbs.pgDb.ExecContext(ctx, sqlStmt); err != nil {
		logger.Error("%s error: %s", sqlStmt, err.Error())
		return err
	}
	return nil
}

//endregion

// region PRIVATE SECTION ----------------------------------------------------------------------------------------------

// publishChange publishes an entity mutation event to the configured message bus.
func (dbs *MySqlDatabase) publishChange(ctx context.Context, action entity.EntityAction, ent entity.Entity) {
	if dbs.bus == nil || ent == nil {
		return
	}

	topic := fmt.Sprintf("%s-%s-%s", messaging.EntityMessageTopic, ent.TABLE(), ent.KEY())
	addressee := reflect.TypeOf(ent).String()
	if idx := strings.LastIndex(addressee, "."); idx >= 0 {
		addressee = addressee[idx+1:]
	}

	msg := messaging.EntityMessage{
		BaseMessage: messaging.BaseMessage{
			MsgTopic:     topic,
			MsgOpCode:    int(action),
			MsgAddressee: addressee,
			MsgSessionId: ent.ID(),
		},
		MsgPayload: ent,
	}
	if err := dbs.bus.Publish(ensureContext(ctx), &msg); err != nil {
		logger.Warn("error publishing change: %s", err.Error())
	}
}

// endregion

// region Datastore methods --------------------------------------------------------------------------------------------

// IndexExists checks whether an index exists (not yet implemented).
func (dbs *MySqlDatabase) IndexExists(ctx context.Context, indexName string) bool {
	return false
}

// CreateIndex creates an index without mapping (not yet implemented).
func (dbs *MySqlDatabase) CreateIndex(ctx context.Context, indexName string) (string, error) {
	return indexName, fmt.Errorf("not implemented")
}

// CreateEntityIndex creates an index for an entity (not yet implemented).
func (dbs *MySqlDatabase) CreateEntityIndex(ctx context.Context, factory entity.EntityFactory, key string) (string, error) {
	return key, fmt.Errorf("not implemented")
}

// ListIndices returns all indices matching the pattern (not yet implemented).
func (dbs *MySqlDatabase) ListIndices(ctx context.Context, pattern string) (map[string]int, error) {
	return nil, fmt.Errorf("not implemented")
}

// DropIndex drops an index (not yet implemented).
func (dbs *MySqlDatabase) DropIndex(ctx context.Context, indexName string) (bool, error) {
	return false, fmt.Errorf("not implemented")
}

// endregion
