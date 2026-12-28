package mysql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
)

func isSupportedAggFunc(fn database.AggFunc) bool {
	switch fn {
	case database.COUNT, database.AVG, database.SUM, database.MIN, database.MAX:
		return true
	default:
		return false
	}
}

// region mySql query internal structure ----------------------------------------------------------------------------

type mSqlDatabaseQuery struct {
	db         *MySqlDatabase                         // Reference to the underlying MySqlDatabase
	factory    entity.EntityFactory                   // Entity factory function
	allFilters [][]database.QueryFilter               // Groups of AND filters
	anyFilters [][]database.QueryFilter               // Groups of OR filters
	ascOrders  []any                                  // Fields ordered ASC
	descOrders []any                                  // Fields ordered DESC
	callbacks  []func(in entity.Entity) entity.Entity // Entity transformation callbacks
	page       int                                    // Page number (for pagination)
	limit      int                                    // Page size (for pagination)
	rangeField string                                 // Field name for range filter (timestamp field)
	rangeFrom  entity.Timestamp                       // Start timestamp for range filter
	rangeTo    entity.Timestamp                       // End timestamp for range filter
}

// unsupportedAdvancedQuery wraps mSqlDatabaseQuery and returns database.NOT_IMPLEMENTED for analytic queries.
type unsupportedAdvancedQuery struct {
	*mSqlDatabaseQuery
}

func (u *unsupportedAdvancedQuery) Sum(string) database.IAnalyticQuery         { return u }
func (u *unsupportedAdvancedQuery) Min(string) database.IAnalyticQuery         { return u }
func (u *unsupportedAdvancedQuery) Max(string) database.IAnalyticQuery         { return u }
func (u *unsupportedAdvancedQuery) Avg(string) database.IAnalyticQuery         { return u }
func (u *unsupportedAdvancedQuery) CountAll(string) database.IAnalyticQuery    { return u }
func (u *unsupportedAdvancedQuery) CountUnique(string) database.IAnalyticQuery { return u }
func (u *unsupportedAdvancedQuery) GroupBy(string, entity.TimePeriodCode) database.IAnalyticQuery {
	return u
}
func (u *unsupportedAdvancedQuery) Compute(context.Context) ([]entity.Entity, error) {
	return nil, errors.New(database.NOT_IMPLEMENTED)
}

// endregion

// region Query Construction Methods -----------------------------------------------------------------------------------

// Apply adds a callback to apply on each result entity in the query.
func (s *mSqlDatabaseQuery) Apply(cb func(in entity.Entity) entity.Entity) database.IQuery {
	if cb != nil {
		s.callbacks = append(s.callbacks, cb)
	}
	return s
}

// Filter adds a single field filter.
func (s *mSqlDatabaseQuery) Filter(filter database.QueryFilter) database.IQuery {
	if filter != nil && filter.IsActive() {
		s.allFilters = append(s.allFilters, []database.QueryFilter{filter})
	}
	return s
}

// Range adds a time frame filter on a specific time field.
func (s *mSqlDatabaseQuery) Range(field string, from entity.Timestamp, to entity.Timestamp) database.IQuery {
	s.rangeField = field
	s.rangeFrom = from
	s.rangeTo = to
	return s
}

// MatchAll adds a list of filters that must all be satisfied (AND).
func (s *mSqlDatabaseQuery) MatchAll(filters ...database.QueryFilter) database.IQuery {
	list := make([]database.QueryFilter, 0, len(filters))
	for _, filter := range filters {
		if filter != nil && filter.IsActive() {
			list = append(list, filter)
		}
	}
	if len(list) > 0 {
		s.allFilters = append(s.allFilters, list)
	}
	return s
}

// MatchAny adds a list of filters where any filter may be satisfied (OR).
func (s *mSqlDatabaseQuery) MatchAny(filters ...database.QueryFilter) database.IQuery {
	list := make([]database.QueryFilter, 0, len(filters))
	for _, filter := range filters {
		if filter != nil && filter.IsActive() {
			list = append(list, filter)
		}
	}
	if len(list) > 0 {
		s.anyFilters = append(s.anyFilters, list)
	}
	return s
}

// Sort adds a sort order by field in the form "field_name" / "field_name+" (ASC) or "field_name-" (DESC).
func (s *mSqlDatabaseQuery) Sort(sort string) database.IQuery {
	if sort == "" {
		return s
	}

	if strings.HasSuffix(sort, "-") {
		s.descOrders = append(s.descOrders, sort[:len(sort)-1])
	} else if strings.HasSuffix(sort, "+") {
		s.ascOrders = append(s.ascOrders, sort[:len(sort)-1])
	} else {
		s.ascOrders = append(s.ascOrders, sort)
	}
	return s
}

// Limit sets the page size limit for pagination.
func (s *mSqlDatabaseQuery) Limit(limit int) database.IQuery {
	s.limit = limit
	return s
}

// Page sets the requested page number for pagination.
func (s *mSqlDatabaseQuery) Page(page int) database.IQuery {
	s.page = page
	return s
}

// endregion

// region QueryBuilder Execution Methods -------------------------------------------------------------------------------

// List executes a query to fetch entities by IDs (filter criteria are ignored).
func (s *mSqlDatabaseQuery) List(ctx context.Context, entityIDs []string, keys ...string) ([]entity.Entity, error) {
	ctx = ensureContext(ctx)

	result, err := s.db.List(ctx, s.factory, entityIDs, keys...)
	if err != nil {
		return nil, err
	}

	out := make([]entity.Entity, 0, len(result))
	for _, ent := range result {
		if transformed := s.processCallbacks(ent); transformed != nil {
			out = append(out, transformed)
		}
	}
	return out, nil
}

// Find executes the query based on criteria, sort order, and pagination, applying callbacks to each entity.
func (s *mSqlDatabaseQuery) Find(ctx context.Context, keys ...string) ([]entity.Entity, int64, error) {
	ctx = ensureContext(ctx)

	sqlStmt, args, err := s.buildStatement(keys...)
	if err != nil {
		return nil, 0, err
	}

	statement, err := s.db.pgDb.PrepareContext(ctx, sqlStmt)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = statement.Close() }()

	rows, err := statement.QueryContext(ctx, args...)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()

	out := make([]entity.Entity, 0)
	for rows.Next() {
		ent, uErr := s.unMarshal(s.scanRow(rows))
		if uErr != nil {
			return nil, 0, uErr
		}
		if transformed := s.processCallbacks(ent); transformed != nil {
			out = append(out, transformed)
		}
	}
	if err = rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("error iterating over rows: %w", err)
	}

	total, err := s.Count(ctx, keys...)
	if err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// Select executes the query and retrieves validated fields (optionally aliased with "as") as entity.Json maps.
func (s *mSqlDatabaseQuery) Select(ctx context.Context, fields ...string) ([]entity.Json, error) {
	ctx = ensureContext(ctx)

	tblName := tableName(s.factory().TABLE())
	if err := validateIdentifier(tblName); err != nil {
		return nil, err
	}

	where, args, err := s.buildCriteria()
	if err != nil {
		return nil, err
	}
	order, err := s.buildOrder()
	if err != nil {
		return nil, err
	}
	limit := s.buildLimit()

	sqlStmt := fmt.Sprintf("SELECT `id` FROM `%s` %s %s %s", tblName, where, order, limit)
	if len(fields) > 0 {
		fieldArr := make([]string, 0, len(fields))
		for i, field := range fields {
			projected, pErr := parseSelectField(field, i)
			if pErr != nil {
				return nil, pErr
			}
			fieldArr = append(fieldArr, projected)
		}
		sqlStmt = fmt.Sprintf("SELECT %s FROM `%s` %s %s %s", strings.Join(fieldArr, ", "), tblName, where, order, limit)
	}

	statement, err := s.db.pgDb.PrepareContext(ctx, sqlStmt)
	if err != nil {
		return nil, err
	}
	defer func() { _ = statement.Close() }()

	rows, err := statement.QueryContext(ctx, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	cols, err := rows.ColumnTypes()
	if err != nil {
		return nil, fmt.Errorf("failed to get column types: %w", err)
	}

	result := make([]entity.Json, 0)
	for rows.Next() {
		values := make([]any, len(cols))
		for i := range cols {
			values[i] = new(string)
		}
		if err = rows.Scan(values...); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		entry := make(entity.Json, len(cols))
		for i, col := range cols {
			entry[col.Name()] = values[i]
		}
		result = append(result, entry)
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over rows: %w", err)
	}

	return result, nil
}

// Count executes the query and returns only the count of matching rows.
func (s *mSqlDatabaseQuery) Count(ctx context.Context, keys ...string) (int64, error) {
	ctx = ensureContext(ctx)

	sqlStmt, args, err := s.buildCountStatement("", string(database.COUNT), keys...)
	if err != nil {
		return 0, err
	}

	statement, err := s.db.pgDb.PrepareContext(ctx, sqlStmt)
	if err != nil {
		return 0, err
	}
	defer func() { _ = statement.Close() }()

	rows, err := statement.QueryContext(ctx, args...)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()

	var total int64
	if rows.Next() {
		if err = rows.Scan(&total); err != nil {
			return 0, fmt.Errorf("failed to scan count: %w", err)
		}
	}
	if err = rows.Err(); err != nil {
		return 0, fmt.Errorf("error iterating over rows: %w", err)
	}
	return total, nil
}

// Aggregation executes an aggregation function (count, avg, sum, min, max) on the given field.
func (s *mSqlDatabaseQuery) Aggregation(ctx context.Context, field string, function database.AggFunc, keys ...string) (float64, error) {
	ctx = ensureContext(ctx)

	if !isSupportedAggFunc(function) {
		return 0, fmt.Errorf("function %s not supported", function)
	}
	sqlStmt, args, err := s.buildCountStatement(field, string(function), keys...)
	if err != nil {
		return 0, err
	}

	statement, err := s.db.pgDb.PrepareContext(ctx, sqlStmt)
	if err != nil {
		return 0, err
	}
	defer func() { _ = statement.Close() }()

	rows, err := statement.QueryContext(ctx, args...)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()

	var value float64
	if rows.Next() {
		if err = rows.Scan(&value); err != nil {
			return 0, fmt.Errorf("failed to scan aggregation value: %w", err)
		}
	}
	if err = rows.Err(); err != nil {
		return 0, fmt.Errorf("error iterating over rows: %w", err)
	}
	return value, nil
}

// GroupCount executes the query grouped by field and returns the count per group.
func (s *mSqlDatabaseQuery) GroupCount(ctx context.Context, field string, keys ...string) (map[any]int64, int64, error) {
	ctx = ensureContext(ctx)

	result := make(map[any]int64)
	tblName := tableName(s.factory().TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return result, 0, err
	}
	if err := validateIdentifier(field); err != nil {
		return result, 0, err
	}

	where, args, err := s.buildCriteria()
	if err != nil {
		return result, 0, err
	}
	sqlStmt := fmt.Sprintf("SELECT count(*) cnt, JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) grp FROM `%s` %s GROUP BY grp", jsonPath(field), tblName, where)

	statement, err := s.db.pgDb.PrepareContext(ctx, sqlStmt)
	if err != nil {
		return result, 0, err
	}
	defer func() { _ = statement.Close() }()

	rows, err := statement.QueryContext(ctx, args...)
	if err != nil {
		return result, 0, err
	}
	defer func() { _ = rows.Close() }()

	var count, total int64
	var group any
	for rows.Next() {
		if scanErr := rows.Scan(&count, &group); scanErr != nil {
			return result, total, fmt.Errorf("failed to scan group count row: %w", scanErr)
		}
		str := fmt.Sprintf("%v", group)
		if gNum, cErr := strconv.Atoi(str); cErr != nil {
			result[group] = count
		} else {
			result[gNum] = count
		}
		total += count
	}
	if err = rows.Err(); err != nil {
		return result, total, fmt.Errorf("error iterating over rows: %w", err)
	}
	return result, total, nil
}

// GroupAggregation executes an aggregation function grouped by field and returns the value per group.
func (s *mSqlDatabaseQuery) GroupAggregation(ctx context.Context, field string, function database.AggFunc, keys ...string) (map[any]entity.Tuple[int64, float64], float64, error) {
	ctx = ensureContext(ctx)

	if !isSupportedAggFunc(function) {
		return nil, 0, fmt.Errorf("function %s not supported", function)
	}
	result := make(map[any]entity.Tuple[int64, float64])

	tblName := tableName(s.factory().TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return result, 0, err
	}
	if err := validateIdentifier(field); err != nil {
		return result, 0, err
	}

	where, args, err := s.buildCriteria()
	if err != nil {
		return result, 0, err
	}

	path := jsonPath(field)
	aggr := "*"
	if function != database.COUNT {
		aggr = fmt.Sprintf("CAST(JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) AS DOUBLE)", path)
	}
	sqlStmt := fmt.Sprintf("SELECT %s(%s) cnt, JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) grp FROM `%s` %s GROUP BY grp", function, aggr, path, tblName, where)

	statement, err := s.db.pgDb.PrepareContext(ctx, sqlStmt)
	if err != nil {
		return result, 0, err
	}
	defer func() { _ = statement.Close() }()

	rows, err := statement.QueryContext(ctx, args...)
	if err != nil {
		return result, 0, err
	}
	defer func() { _ = rows.Close() }()

	var count, total float64
	var group any
	for rows.Next() {
		if scanErr := rows.Scan(&count, &group); scanErr != nil {
			return result, total, fmt.Errorf("failed to scan group aggregation row: %w", scanErr)
		}
		str := fmt.Sprintf("%v", group)
		if gNum, cErr := strconv.Atoi(str); cErr != nil {
			result[group] = entity.Tuple[int64, float64]{Key: int64(count), Value: count}
		} else {
			result[gNum] = entity.Tuple[int64, float64]{Key: int64(count), Value: count}
		}
		total += count
	}
	if err = rows.Err(); err != nil {
		return result, total, fmt.Errorf("error iterating over rows: %w", err)
	}
	return result, total, nil
}

// Histogram returns time series data points based on timeField and interval.
func (s *mSqlDatabaseQuery) Histogram(ctx context.Context, field string, function database.AggFunc, timeField string, interval time.Duration, keys ...string) (map[entity.Timestamp]entity.Tuple[int64, float64], float64, error) {
	ctx = ensureContext(ctx)

	if !isSupportedAggFunc(function) {
		return nil, 0, fmt.Errorf("function %s not supported", function)
	}
	result := make(map[entity.Timestamp]entity.Tuple[int64, float64])

	tblName := tableName(s.factory().TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return result, 0, err
	}
	if err := validateIdentifier(timeField); err != nil {
		return result, 0, err
	}

	where, args, err := s.buildCriteria()
	if err != nil {
		return result, 0, err
	}

	aggr := "*"
	if function != database.COUNT {
		if err = validateIdentifier(field); err != nil {
			return result, 0, err
		}
		aggr = fmt.Sprintf("CAST(JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) AS DOUBLE)", jsonPath(field))
	}

	bucketExpr := mysqlTimeBucketExpr(timeField, interval)
	sqlStmt := fmt.Sprintf("SELECT %s(%s) cnt, %s dp FROM `%s` %s GROUP BY dp ORDER BY dp", function, aggr, bucketExpr, tblName, where)

	statement, err := s.db.pgDb.PrepareContext(ctx, sqlStmt)
	if err != nil {
		return result, 0, err
	}
	defer func() { _ = statement.Close() }()

	rows, err := statement.QueryContext(ctx, args...)
	if err != nil {
		return result, 0, err
	}
	defer func() { _ = rows.Close() }()

	var count, total float64
	var rTime time.Time
	for rows.Next() {
		if scanErr := rows.Scan(&count, &rTime); scanErr != nil {
			return result, total, fmt.Errorf("failed to scan histogram row: %w", scanErr)
		}
		ts := entity.Timestamp(rTime.Unix() * 1000)
		result[ts] = entity.Tuple[int64, float64]{Key: int64(count), Value: count}
		total += count
	}
	if err = rows.Err(); err != nil {
		return result, total, fmt.Errorf("error iterating over rows: %w", err)
	}
	return result, total, nil
}

// Histogram2D returns two-dimensional time series data points grouped by dim and timeField.
func (s *mSqlDatabaseQuery) Histogram2D(ctx context.Context, field string, function database.AggFunc, dim, timeField string, interval time.Duration, keys ...string) (map[entity.Timestamp]map[any]entity.Tuple[int64, float64], float64, error) {
	ctx = ensureContext(ctx)

	if !isSupportedAggFunc(function) {
		return nil, 0, fmt.Errorf("function %s not supported", function)
	}
	result := make(map[entity.Timestamp]map[any]entity.Tuple[int64, float64])

	tblName := tableName(s.factory().TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return result, 0, err
	}
	if err := validateIdentifier(dim); err != nil {
		return result, 0, err
	}
	if err := validateIdentifier(timeField); err != nil {
		return result, 0, err
	}

	where, args, err := s.buildCriteria()
	if err != nil {
		return result, 0, err
	}

	aggr := "*"
	if function != database.COUNT {
		if err = validateIdentifier(field); err != nil {
			return result, 0, err
		}
		aggr = fmt.Sprintf("CAST(JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) AS DOUBLE)", jsonPath(field))
	}

	bucketExpr := mysqlTimeBucketExpr(timeField, interval)
	sqlStmt := fmt.Sprintf(
		"SELECT %s(%s) cnt, JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) dim, %s dp FROM `%s` %s GROUP BY dp, dim ORDER BY dp",
		function, aggr, jsonPath(dim), bucketExpr, tblName, where,
	)

	statement, err := s.db.pgDb.PrepareContext(ctx, sqlStmt)
	if err != nil {
		return result, 0, err
	}
	defer func() { _ = statement.Close() }()

	rows, err := statement.QueryContext(ctx, args...)
	if err != nil {
		return result, 0, err
	}
	defer func() { _ = rows.Close() }()

	var count, total float64
	var dimVal int
	var rTime time.Time
	for rows.Next() {
		if scanErr := rows.Scan(&count, &dimVal, &rTime); scanErr != nil {
			return result, total, fmt.Errorf("failed to scan histogram2D row: %w", scanErr)
		}
		ts := entity.Timestamp(rTime.Unix() * 1000)
		if _, ok := result[ts]; !ok {
			result[ts] = make(map[any]entity.Tuple[int64, float64])
		}
		result[ts][dimVal] = entity.Tuple[int64, float64]{Key: int64(count), Value: count}
		total += count
	}
	if err = rows.Err(); err != nil {
		return result, total, fmt.Errorf("error iterating over rows: %w", err)
	}
	return result, total, nil
}

// FindSingle executes the query and returns the first matching entity without mutating query limit.
func (s *mSqlDatabaseQuery) FindSingle(ctx context.Context, keys ...string) (entity.Entity, error) {
	ctx = ensureContext(ctx)

	sqlStmt, args, err := s.buildStatementWithLimit(1, keys...)
	if err != nil {
		return nil, err
	}

	statement, err := s.db.pgDb.PrepareContext(ctx, sqlStmt)
	if err != nil {
		return nil, err
	}
	defer func() { _ = statement.Close() }()

	rows, err := statement.QueryContext(ctx, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	if !rows.Next() {
		if err = rows.Err(); err != nil {
			return nil, fmt.Errorf("error iterating over rows: %w", err)
		}
		return nil, fmt.Errorf("not found")
	}

	ent, err := s.unMarshal(s.scanRow(rows))
	if err != nil {
		return nil, err
	}
	return s.processCallbacks(ent), nil
}

// GetMap executes the query and returns the matching entities keyed by entity ID.
func (s *mSqlDatabaseQuery) GetMap(ctx context.Context, keys ...string) (map[string]entity.Entity, error) {
	ctx = ensureContext(ctx)
	out := make(map[string]entity.Entity)

	sqlStmt, args, err := s.buildStatement(keys...)
	if err != nil {
		return nil, err
	}

	statement, err := s.db.pgDb.PrepareContext(ctx, sqlStmt)
	if err != nil {
		return nil, err
	}
	defer func() { _ = statement.Close() }()

	rows, err := statement.QueryContext(ctx, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		ent, uErr := s.unMarshal(s.scanRow(rows))
		if uErr != nil {
			return nil, uErr
		}
		if transformed := s.processCallbacks(ent); transformed != nil {
			out[transformed.ID()] = transformed
		}
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over rows: %w", err)
	}
	return out, nil
}

// GetIDs executes the query and returns the IDs of all matching entities.
func (s *mSqlDatabaseQuery) GetIDs(ctx context.Context, keys ...string) ([]string, error) {
	ctx = ensureContext(ctx)
	out := make([]string, 0)

	sqlStmt, args, err := s.buildIdStatement(keys...)
	if err != nil {
		return nil, err
	}

	statement, err := s.db.pgDb.PrepareContext(ctx, sqlStmt)
	if err != nil {
		return nil, err
	}
	defer func() { _ = statement.Close() }()

	rows, err := statement.QueryContext(ctx, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var id string
		if scanErr := rows.Scan(&id); scanErr != nil {
			return nil, fmt.Errorf("failed to scan id: %w", scanErr)
		}
		out = append(out, id)
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over rows: %w", err)
	}
	return out, nil
}

// Delete removes entities matching the query criteria.
func (s *mSqlDatabaseQuery) Delete(ctx context.Context, keys ...string) (int64, error) {
	ctx = ensureContext(ctx)

	tblName := tableName(s.factory().TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return 0, err
	}

	where, args, err := s.buildCriteria()
	if err != nil {
		return 0, err
	}
	limit := s.buildLimit()

	sqlStmt := fmt.Sprintf("DELETE FROM `%s` %s %s", tblName, where, limit)
	res, ser := s.db.pgDb.ExecContext(ctx, sqlStmt, args...)
	if ser != nil {
		return 0, ser
	}
	return res.RowsAffected()
}

// SetField updates a single field on all documents matching the query criteria.
func (s *mSqlDatabaseQuery) SetField(ctx context.Context, field string, value any, keys ...string) (int64, error) {
	return s.SetFields(ctx, map[string]any{field: value}, keys...)
}

// SetFields updates multiple fields on all documents matching the query criteria using JSON_SET.
func (s *mSqlDatabaseQuery) SetFields(ctx context.Context, fields map[string]any, keys ...string) (int64, error) {
	ctx = ensureContext(ctx)
	if len(fields) == 0 {
		return 0, ctx.Err()
	}

	tblName := tableName(s.factory().TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return 0, err
	}

	sortedFields := slices.Sorted(maps.Keys(fields))
	parts := make([]string, 0, len(sortedFields))
	allArgs := make([]any, 0, len(sortedFields))
	for _, f := range sortedFields {
		if err := validateIdentifier(f); err != nil {
			return 0, err
		}
		valJSON, err := json.Marshal(fields[f])
		if err != nil {
			return 0, fmt.Errorf("failed to marshal field value for %q: %w", f, err)
		}
		parts = append(parts, fmt.Sprintf("'%s', CAST(? AS JSON)", jsonPath(f)))
		allArgs = append(allArgs, string(valJSON))
	}

	where, args, err := s.buildCriteria()
	if err != nil {
		return 0, err
	}
	allArgs = append(allArgs, args...)

	sqlStmt := fmt.Sprintf("UPDATE `%s` SET `data` = JSON_SET(`data`, %s) %s", tblName, strings.Join(parts, ", "), where)
	res, er := s.db.pgDb.ExecContext(ctx, sqlStmt, allArgs...)
	if er != nil {
		return 0, er
	}
	return res.RowsAffected()
}

// endregion

// region Query ToString Methods ---------------------------------------------------------------------------------------

// ToString returns the string representation of the query.
func (s *mSqlDatabaseQuery) ToString() string {
	bytes, err := entity.Marshal(s)
	if err != nil {
		return err.Error()
	}
	return string(bytes)
}

// endregion

// region Query Internal Methods ---------------------------------------------------------------------------------------

func (s *mSqlDatabaseQuery) scanRow(rows *sql.Rows) (*entity.JsonDoc, error) {
	var jsonDoc entity.JsonDoc
	if err := rows.Scan(&jsonDoc.Id, &jsonDoc.Data); err != nil {
		return nil, fmt.Errorf("failed to scan row: %w", err)
	}
	return &jsonDoc, nil
}

func (s *mSqlDatabaseQuery) unMarshal(jsonDoc *entity.JsonDoc, errIn error) (entity.Entity, error) {
	if errIn != nil {
		return nil, errIn
	}

	ent := s.factory()
	if err := entity.Unmarshal([]byte(jsonDoc.Data), &ent); err != nil {
		return nil, fmt.Errorf("failed to unmarshal entity %s: %w", jsonDoc.Id, err)
	}
	return ent, nil
}

func (s *mSqlDatabaseQuery) processCallbacks(in entity.Entity) entity.Entity {
	out := in
	for _, cb := range s.callbacks {
		out = cb(out)
		if out == nil {
			return nil
		}
	}
	return out
}

// endregion
