package mysql

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
)

// region Query helper Methods -----------------------------------------------------------------------------------------

// buildStatement builds a SELECT `id`, `data` statement using the query's configured limit and page.
func (s *mSqlDatabaseQuery) buildStatement(keys ...string) (string, []any, error) {
	return s.buildStatementWithLimit(s.limit, keys...)
}

// buildStatementWithLimit builds a SELECT `id`, `data` statement without mutating s.limit.
func (s *mSqlDatabaseQuery) buildStatementWithLimit(limitOverride int, keys ...string) (string, []any, error) {
	tblName := tableName(s.factory().TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return "", nil, err
	}

	where, args, err := s.buildCriteria()
	if err != nil {
		return "", nil, err
	}
	order, err := s.buildOrder()
	if err != nil {
		return "", nil, err
	}
	limit := s.buildLimitFor(limitOverride, s.page)

	sqlStmt := fmt.Sprintf("SELECT `id`, `data` FROM `%s` %s %s %s", tblName, where, order, limit)
	return sqlStmt, args, nil
}

// buildCountStatement builds an aggregation SQL statement.
// Supported functions: count, sum, avg, min, max.
func (s *mSqlDatabaseQuery) buildCountStatement(field, function string, keys ...string) (string, []any, error) {
	tblName := tableName(s.factory().TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return "", nil, err
	}

	where, args, err := s.buildCriteria()
	if err != nil {
		return "", nil, err
	}

	aggr := "*"
	if function != string(database.COUNT) {
		if err = validateIdentifier(field); err != nil {
			return "", nil, err
		}
		aggr = fmt.Sprintf("CAST(JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) AS DOUBLE)", jsonPath(field))
	}
	sqlStmt := fmt.Sprintf("SELECT %s(%s) AS aggr FROM `%s` %s", function, aggr, tblName, where)
	return sqlStmt, args, nil
}

// buildIdStatement builds a SELECT `id` statement using the query criteria, order, and pagination.
func (s *mSqlDatabaseQuery) buildIdStatement(keys ...string) (string, []any, error) {
	tblName := tableName(s.factory().TABLE(), keys...)
	if err := validateIdentifier(tblName); err != nil {
		return "", nil, err
	}

	where, args, err := s.buildCriteria()
	if err != nil {
		return "", nil, err
	}
	order, err := s.buildOrder()
	if err != nil {
		return "", nil, err
	}
	limit := s.buildLimitFor(s.limit, s.page)

	sqlStmt := fmt.Sprintf("SELECT `id` FROM `%s` %s %s %s", tblName, where, order, limit)
	return sqlStmt, args, nil
}

// buildCriteria builds a WHERE clause using MySQL '?' placeholders without mutating query state.
func (s *mSqlDatabaseQuery) buildCriteria() (string, []any, error) {
	parts := make([]string, 0, len(s.allFilters)+len(s.anyFilters)+1)
	args := make([]any, 0)

	// Match-all (AND) conditions
	for _, list := range s.allFilters {
		for _, fq := range list {
			part, partArgs, err := s.buildFilter(fq)
			if err != nil {
				return "", nil, err
			}
			if len(part) > 0 {
				parts = append(parts, part)
				if len(partArgs) > 0 {
					args = append(args, partArgs...)
				}
			}
		}
	}

	// Match-any (OR) conditions
	for _, list := range s.anyFilters {
		orParts := make([]string, 0, len(list))
		for _, fq := range list {
			part, partArgs, err := s.buildFilter(fq)
			if err != nil {
				return "", nil, err
			}
			if len(part) > 0 {
				orParts = append(orParts, part)
				if len(partArgs) > 0 {
					args = append(args, partArgs...)
				}
			}
		}

		if len(orParts) > 0 {
			orConditions := fmt.Sprintf("(%s)", strings.Join(orParts, " OR "))
			parts = append(parts, orConditions)
		}
	}

	// Range filter (applied unconditionally without mutating s.allFilters)
	if len(s.rangeField) > 0 {
		rangeFilter := database.F(s.rangeField).Between(s.rangeFrom, s.rangeTo)
		part, partArgs, err := s.buildFilter(rangeFilter)
		if err != nil {
			return "", nil, err
		}
		if len(part) > 0 {
			parts = append(parts, part)
			if len(partArgs) > 0 {
				args = append(args, partArgs...)
			}
		}
	}

	if len(parts) > 0 {
		return fmt.Sprintf("WHERE %s", strings.Join(parts, " AND ")), args, nil
	}
	return "", args, nil
}

// buildOrder builds the ORDER BY clause based on the query's sort fields.
func (s *mSqlDatabaseQuery) buildOrder() (string, error) {
	l := len(s.ascOrders) + len(s.descOrders)
	if l == 0 {
		return "", nil
	}
	fields := make([]string, 0, l)
	for _, field := range s.ascOrders {
		fieldName := fmt.Sprint(field)
		if err := validateIdentifier(fieldName); err != nil {
			return "", err
		}
		if fieldName == "id" {
			fields = append(fields, "`id` ASC")
		} else {
			fields = append(fields, fmt.Sprintf("JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) ASC", jsonPath(fieldName)))
		}
	}
	for _, field := range s.descOrders {
		fieldName := fmt.Sprint(field)
		if err := validateIdentifier(fieldName); err != nil {
			return "", err
		}
		if fieldName == "id" {
			fields = append(fields, "`id` DESC")
		} else {
			fields = append(fields, fmt.Sprintf("JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) DESC", jsonPath(fieldName)))
		}
	}

	return fmt.Sprintf("ORDER BY %s", strings.Join(fields, " , ")), nil
}

// buildLimit builds the LIMIT/OFFSET clause for pagination using s.limit and s.page.
func (s *mSqlDatabaseQuery) buildLimit() string {
	return s.buildLimitFor(s.limit, s.page)
}

func (s *mSqlDatabaseQuery) buildLimitFor(limit, page int) string {
	if limit <= 0 {
		return ""
	}
	if page < 2 {
		return fmt.Sprintf("LIMIT %d", limit)
	}
	offset := (page - 1) * limit
	return fmt.Sprintf("LIMIT %d OFFSET %d", limit, offset)
}

// parseSelectField validates a Select column expression ("field" or "field as alias")
// and converts it to a safe MySQL projection expression.
func parseSelectField(expr string, defaultIdx int) (string, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return "", fmt.Errorf("select field expression must not be empty")
	}

	lower := strings.ToLower(trimmed)
	field := trimmed
	alias := fmt.Sprintf("field%d", defaultIdx)
	if idx := strings.Index(lower, " as "); idx >= 0 {
		rest := trimmed[idx+4:]
		if strings.Contains(strings.ToLower(rest), " as ") {
			return "", fmt.Errorf("invalid select expression %q: multiple alias clauses", expr)
		}
		field = strings.TrimSpace(trimmed[:idx])
		alias = strings.TrimSpace(rest)
	}

	if err := validateIdentifier(field); err != nil {
		return "", fmt.Errorf("invalid select field %q: %w", expr, err)
	}
	if err := validateIdentifier(alias); err != nil {
		return "", fmt.Errorf("invalid select alias %q: %w", alias, err)
	}

	if field == "id" {
		return fmt.Sprintf("`id` AS `%s`", alias), nil
	}
	return fmt.Sprintf("JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) AS `%s`", jsonPath(field), alias), nil
}

// buildFilter converts a QueryFilter into a parameterized MySQL predicate.
func (s *mSqlDatabaseQuery) buildFilter(qf database.QueryFilter) (string, []any, error) {
	values := qf.GetValues()
	if len(values) == 0 {
		return "", nil, nil
	}

	rawField := qf.GetField()
	if err := validateIdentifier(rawField); err != nil {
		return "", nil, err
	}

	fieldName := "`id`"
	if rawField != "id" {
		fieldName = s.getCastField(qf)
	}

	switch qf.GetOperator() {
	case database.Eq:
		return fmt.Sprintf("(%s = ?)", fieldName), values[:1], nil
	case database.Neq:
		return fmt.Sprintf("(%s != ?)", fieldName), values[:1], nil
	case database.Gt:
		return fmt.Sprintf("(%s > ?)", fieldName), values[:1], nil
	case database.Gte:
		return fmt.Sprintf("(%s >= ?)", fieldName), values[:1], nil
	case database.Lt:
		return fmt.Sprintf("(%s < ?)", fieldName), values[:1], nil
	case database.Lte:
		return fmt.Sprintf("(%s <= ?)", fieldName), values[:1], nil
	case database.Like:
		sqlPart, args := s.buildFilterLike(fieldName, qf)
		return sqlPart, args, nil
	case database.NotLike:
		sqlPart, args := s.buildFilterNotLike(fieldName, qf)
		return sqlPart, args, nil
	case database.In:
		sqlPart, args := s.buildFilterIn(fieldName, qf)
		return sqlPart, args, nil
	case database.NotIn:
		sqlPart, args := s.buildFilterNotIn(fieldName, qf)
		return sqlPart, args, nil
	case database.Between:
		if len(values) < 2 {
			return "", nil, fmt.Errorf("between filter for field %q requires 2 values, got %d", rawField, len(values))
		}
		return fmt.Sprintf("(%s BETWEEN ? AND ?)", fieldName), values[:2], nil
	case database.Contains:
		valJSON, err := json.Marshal(values[0])
		if err != nil {
			return "", nil, fmt.Errorf("failed to marshal contains value for field %q: %w", rawField, err)
		}
		return fmt.Sprintf("JSON_CONTAINS(JSON_EXTRACT(`data`, '%s'), CAST(? AS JSON))", jsonPath(rawField)), []any{string(valJSON)}, nil
	case database.NotContains:
		valJSON, err := json.Marshal(values[0])
		if err != nil {
			return "", nil, fmt.Errorf("failed to marshal not-contains value for field %q: %w", rawField, err)
		}
		return fmt.Sprintf("NOT JSON_CONTAINS(JSON_EXTRACT(`data`, '%s'), CAST(? AS JSON))", jsonPath(rawField)), []any{string(valJSON)}, nil
	default:
		return fmt.Sprintf("(%s = ?)", fieldName), values[:1], nil
	}
}

// buildFilterLike builds a case-insensitive LIKE predicate.
func (s *mSqlDatabaseQuery) buildFilterLike(fieldName string, qf database.QueryFilter) (string, []any) {
	values := qf.GetValues()
	args := make([]any, 0, len(values))
	parts := make([]string, 0, len(values))

	for _, value := range values {
		parts = append(parts, fmt.Sprintf("(LOWER(%s) LIKE LOWER(?))", fieldName))
		args = append(args, parseWildcards(fmt.Sprintf("%v", value)))
	}
	return fmt.Sprintf("(%s)", strings.Join(parts, " OR ")), args
}

// buildFilterNotLike builds a case-insensitive NOT LIKE predicate.
func (s *mSqlDatabaseQuery) buildFilterNotLike(fieldName string, qf database.QueryFilter) (string, []any) {
	values := qf.GetValues()
	args := make([]any, 0, len(values))
	parts := make([]string, 0, len(values))

	for _, value := range values {
		parts = append(parts, fmt.Sprintf("(LOWER(%s) NOT LIKE LOWER(?))", fieldName))
		args = append(args, parseWildcards(fmt.Sprintf("%v", value)))
	}
	return fmt.Sprintf("(%s)", strings.Join(parts, " OR ")), args
}

// parseWildcards translates '*' wildcards to SQL '%' wildcards.
func parseWildcards(value string) string {
	if strings.Contains(value, "*") {
		return strings.ReplaceAll(value, "*", "%")
	}
	if strings.Contains(value, "%") {
		return value
	}
	return fmt.Sprintf("%%%s%%", value)
}

func (s *mSqlDatabaseQuery) flattenFilterValues(qf database.QueryFilter) []any {
	values := qf.GetValues()
	list := make([]any, 0, len(values))
	for _, val := range values {
		if val != nil && reflect.TypeOf(val).Kind() == reflect.Slice {
			list = append(list, s.convertAnyArray(val)...)
		} else {
			list = append(list, val)
		}
	}
	return list
}

// buildFilterIn builds a MySQL IN (?, ...) predicate with flattened slice elements.
func (s *mSqlDatabaseQuery) buildFilterIn(fieldName string, qf database.QueryFilter) (string, []any) {
	list := s.flattenFilterValues(qf)
	if len(list) == 0 {
		return "(1 = 0)", nil
	}
	return fmt.Sprintf("(%s IN (%s))", fieldName, sqlPlaceholders(len(list))), list
}

// buildFilterNotIn builds a MySQL NOT IN (?, ...) predicate with flattened slice elements.
func (s *mSqlDatabaseQuery) buildFilterNotIn(fieldName string, qf database.QueryFilter) (string, []any) {
	list := s.flattenFilterValues(qf)
	if len(list) == 0 {
		return "(1 = 1)", nil
	}
	return fmt.Sprintf("(%s NOT IN (%s))", fieldName, sqlPlaceholders(len(list))), list
}

// getCastField returns the MySQL JSON extraction expression cast to the value's SQL type.
func (s *mSqlDatabaseQuery) getCastField(qf database.QueryFilter) string {
	path := jsonPath(qf.GetField())
	values := qf.GetValues()
	if len(values) == 0 {
		return fmt.Sprintf("JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s'))", path)
	}

	switch values[0].(type) {
	case int, int32, int64, uint, uint32, uint64, entity.Timestamp:
		return fmt.Sprintf("CAST(JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) AS SIGNED)", path)
	case float32, float64:
		return fmt.Sprintf("CAST(JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) AS DOUBLE)", path)
	default:
		return fmt.Sprintf("JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s'))", path)
	}
}

// mysqlTimeBucketExpr builds a MySQL expression that truncates an epoch-millisecond JSON field to interval buckets.
func mysqlTimeBucketExpr(timeField string, interval time.Duration) string {
	tsExpr := fmt.Sprintf("FROM_UNIXTIME(CAST(JSON_UNQUOTE(JSON_EXTRACT(`data`, '%s')) AS UNSIGNED) / 1000)", jsonPath(timeField))
	if interval == time.Hour*24*7 {
		return fmt.Sprintf("TIMESTAMP(DATE_SUB(DATE(%s), INTERVAL WEEKDAY(%s) DAY))", tsExpr, tsExpr)
	}

	dateFormat := "%Y-%m-%d %H:%i:00"
	switch interval {
	case time.Minute:
		dateFormat = "%Y-%m-%d %H:%i:00"
	case time.Hour:
		dateFormat = "%Y-%m-%d %H:00:00"
	case time.Hour * 24:
		dateFormat = "%Y-%m-%d 00:00:00"
	case time.Hour * 24 * 30:
		dateFormat = "%Y-%m-01 00:00:00"
	}
	return fmt.Sprintf("STR_TO_DATE(DATE_FORMAT(%s, '%s'), '%%Y-%%m-%%d %%H:%%i:%%s')", tsExpr, dateFormat)
}

// endregion

func (s *mSqlDatabaseQuery) convertAnyArray(value any) []any {
	switch v := value.(type) {
	case []any:
		return v
	case []int:
		result := make([]any, len(v))
		for i, item := range v {
			result[i] = item
		}
		return result
	case []uint:
		result := make([]any, len(v))
		for i, item := range v {
			result[i] = item
		}
		return result
	case []int32:
		result := make([]any, len(v))
		for i, item := range v {
			result[i] = item
		}
		return result
	case []int64:
		result := make([]any, len(v))
		for i, item := range v {
			result[i] = item
		}
		return result
	case []uint32:
		result := make([]any, len(v))
		for i, item := range v {
			result[i] = item
		}
		return result
	case []uint64:
		result := make([]any, len(v))
		for i, item := range v {
			result[i] = item
		}
		return result
	case []string:
		result := make([]any, len(v))
		for i, item := range v {
			result[i] = item
		}
		return result
	case []float32:
		result := make([]any, len(v))
		for i, item := range v {
			result[i] = item
		}
		return result
	case []float64:
		result := make([]any, len(v))
		for i, item := range v {
			result[i] = item
		}
		return result
	case []bool:
		result := make([]any, len(v))
		for i, item := range v {
			result[i] = item
		}
		return result
	default:
		return []any{value}
	}
}
