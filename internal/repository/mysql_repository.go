package repository

import (
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"distdb/internal/cluster"
)

var identPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

type Repository struct {
	db        *sql.DB
	namespace string
}

func New(db *sql.DB, namespace string) *Repository {
	return &Repository{
		db:        db,
		namespace: normalizeIdentifier(namespace),
	}
}

func (r *Repository) CreateDatabase(name string) error {
	dbName, err := r.quoteDatabase(name)
	if err != nil {
		return err
	}
	_, err = r.db.Exec("CREATE DATABASE IF NOT EXISTS " + dbName)
	return err
}

func (r *Repository) DropDatabase(name string) error {
	dbName, err := r.quoteDatabase(name)
	if err != nil {
		return err
	}
	_, err = r.db.Exec("DROP DATABASE IF EXISTS " + dbName)
	return err
}

func (r *Repository) CreateTable(req cluster.TableRequest) error {
	dbName, err := r.quoteDatabase(req.Database)
	if err != nil {
		return err
	}
	tableName, err := quoteIdentifier(req.Table)
	if err != nil {
		return err
	}
	if len(req.Columns) == 0 {
		return errors.New("at least one column is required")
	}

	parts := make([]string, 0, len(req.Columns)+1)
	for _, column := range req.Columns {
		colName, err := quoteIdentifier(column.Name)
		if err != nil {
			return err
		}
		line := fmt.Sprintf("%s %s", colName, strings.ToUpper(column.Type))
		if !column.Nullable {
			line += " NOT NULL"
		}
		if column.AutoIncrement {
			line += " AUTO_INCREMENT"
		}
		parts = append(parts, line)
		if column.PrimaryKey {
			parts = append(parts, "PRIMARY KEY ("+colName+")")
		}
	}

	query := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.%s (%s)", dbName, tableName, strings.Join(parts, ", "))
	_, err = r.db.Exec(query)
	return err
}

func (r *Repository) DeleteTable(database, table string) error {
	dbName, err := r.quoteDatabase(database)
	if err != nil {
		return err
	}
	tableName, err := quoteIdentifier(table)
	if err != nil {
		return err
	}
	_, err = r.db.Exec("DROP TABLE IF EXISTS " + dbName + "." + tableName)
	return err
}

func (r *Repository) InsertRecord(req cluster.RecordInsertRequest) error {
	tableRef, err := r.tableRef(req.Database, req.Table)
	if err != nil {
		return err
	}
	if len(req.Values) == 0 {
		return errors.New("values cannot be empty")
	}
	keys := sortedKeys(req.Values)
	cols := make([]string, 0, len(keys))
	holders := make([]string, 0, len(keys))
	args := make([]any, 0, len(keys))
	for _, key := range keys {
		col, err := quoteIdentifier(key)
		if err != nil {
			return err
		}
		cols = append(cols, col)
		holders = append(holders, "?")
		args = append(args, req.Values[key])
	}
	query := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", tableRef, strings.Join(cols, ", "), strings.Join(holders, ", "))
	_, err = r.db.Exec(query, args...)
	return err
}

func (r *Repository) UpdateRecords(req cluster.RecordUpdateRequest) (int64, error) {
	tableRef, err := r.tableRef(req.Database, req.Table)
	if err != nil {
		return 0, err
	}
	if len(req.Values) == 0 {
		return 0, errors.New("values cannot be empty")
	}

	setKeys := sortedKeys(req.Values)
	sets := make([]string, 0, len(setKeys))
	args := make([]any, 0, len(setKeys)+len(req.Filters))
	for _, key := range setKeys {
		col, err := quoteIdentifier(key)
		if err != nil {
			return 0, err
		}
		sets = append(sets, col+" = ?")
		args = append(args, req.Values[key])
	}

	whereClause, whereArgs, err := buildWhere(req.Filters)
	if err != nil {
		return 0, err
	}
	args = append(args, whereArgs...)
	query := fmt.Sprintf("UPDATE %s SET %s %s", tableRef, strings.Join(sets, ", "), whereClause)
	result, err := r.db.Exec(query, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (r *Repository) DeleteRecords(req cluster.RecordDeleteRequest) (int64, error) {
	tableRef, err := r.tableRef(req.Database, req.Table)
	if err != nil {
		return 0, err
	}
	whereClause, args, err := buildWhere(req.Filters)
	if err != nil {
		return 0, err
	}
	query := fmt.Sprintf("DELETE FROM %s %s", tableRef, whereClause)
	result, err := r.db.Exec(query, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (r *Repository) SelectRecords(database, table string, filters map[string]any, limit, offset int) ([]map[string]any, error) {
	tableRef, err := r.tableRef(database, table)
	if err != nil {
		return nil, err
	}
	whereClause, args, err := buildWhere(filters)
	if err != nil {
		return nil, err
	}
	query := fmt.Sprintf("SELECT * FROM %s %s LIMIT %d OFFSET %d", tableRef, whereClause, limit, offset)
	rows, err := r.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return rowsToMaps(rows)
}

func (r *Repository) SearchRecords(database, table, column, keyword string, limit int) ([]map[string]any, error) {
	tableRef, err := r.tableRef(database, table)
	if err != nil {
		return nil, err
	}
	col, err := quoteIdentifier(column)
	if err != nil {
		return nil, err
	}
	query := fmt.Sprintf("SELECT * FROM %s WHERE %s LIKE ? LIMIT %d", tableRef, col, limit)
	rows, err := r.db.Query(query, "%"+keyword+"%")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return rowsToMaps(rows)
}

func rowsToMaps(rows *sql.Rows) ([]map[string]any, error) {
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	result := make([]map[string]any, 0)
	for rows.Next() {
		values := make([]any, len(columns))
		ptrs := make([]any, len(columns))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		row := make(map[string]any, len(columns))
		for i, column := range columns {
			if bytes, ok := values[i].([]byte); ok {
				row[column] = string(bytes)
			} else {
				row[column] = values[i]
			}
		}
		result = append(result, row)
	}
	return result, rows.Err()
}

func buildWhere(filters map[string]any) (string, []any, error) {
	if len(filters) == 0 {
		return "", nil, nil
	}
	keys := sortedKeys(filters)
	clauses := make([]string, 0, len(keys))
	args := make([]any, 0, len(keys))
	for _, key := range keys {
		col, err := quoteIdentifier(key)
		if err != nil {
			return "", nil, err
		}
		clauses = append(clauses, col+" = ?")
		args = append(args, filters[key])
	}
	return "WHERE " + strings.Join(clauses, " AND "), args, nil
}

func (r *Repository) tableRef(database, table string) (string, error) {
	dbName, err := r.quoteDatabase(database)
	if err != nil {
		return "", err
	}
	tableName, err := quoteIdentifier(table)
	if err != nil {
		return "", err
	}
	return dbName + "." + tableName, nil
}

func (r *Repository) quoteDatabase(name string) (string, error) {
	physicalName := name
	if r.namespace != "" {
		physicalName = r.namespace + "__" + name
	}
	return quoteIdentifier(physicalName)
}

func quoteIdentifier(value string) (string, error) {
	if !identPattern.MatchString(value) {
		return "", fmt.Errorf("invalid identifier: %s", value)
	}
	return "`" + value + "`", nil
}

func normalizeIdentifier(value string) string {
	var b strings.Builder
	for _, ch := range value {
		switch {
		case ch >= 'a' && ch <= 'z':
			b.WriteRune(ch)
		case ch >= 'A' && ch <= 'Z':
			b.WriteRune(ch + ('a' - 'A'))
		case ch >= '0' && ch <= '9':
			b.WriteRune(ch)
		default:
			b.WriteByte('_')
		}
	}

	normalized := strings.Trim(b.String(), "_")
	if normalized == "" {
		return ""
	}
	if normalized[0] >= '0' && normalized[0] <= '9' {
		normalized = "node_" + normalized
	}
	return normalized
}

func sortedKeys[T any](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
