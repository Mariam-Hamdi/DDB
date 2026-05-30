package db

import (
	"database/sql"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

func Open(dsn string) (*sql.DB, error) {
	conn, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	conn.SetConnMaxLifetime(10 * time.Minute)
	conn.SetMaxOpenConns(20)
	conn.SetMaxIdleConns(10)
	if err := conn.Ping(); err != nil {
		return nil, err
	}
	return conn, nil
}
