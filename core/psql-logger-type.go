package core

import (
	"database/sql"
	"fmt"
)

type PostgresTransactionLogger struct {
	events chan<- Event
	errors <-chan error
	db     *sql.DB
}

func (p *PostgresTransactionLogger) WriteDelete(key string) {
	p.events <- Event{
		EventType: EventDelete,
		Key:       key,
	}
}

func (p *PostgresTransactionLogger) WritePut(key, value string) {
	p.events <- Event{
		EventType: EventPut,
		Key:       key,
		Value:     value,
	}
}

func (p *PostgresTransactionLogger) WriteGet(key, value string) {
	p.events <- Event{
		EventType: EventRead,
		Key:       key,
		Value:     value,
	}
}

func (p *PostgresTransactionLogger) Err() <-chan error {
	return p.errors
}

func (p *PostgresTransactionLogger) VerifyTableExists() (bool, error) {
	query := `
		SELECT EXISTS(
			SELECT FROM information_schema.tables
			WHERE table_schema = 'public'
			AND table_name ='transaction'
		);
	`
	var exists bool
	err := p.db.QueryRow(query).Scan(&exists)
	if err != nil {
		return false, err
	}
	return exists, nil
}

func (p *PostgresTransactionLogger) CreateTable() error {
	query := `
			CREATE TABLE IF NOT EXISTS transactions(
				sequence BIGSERIAL PRIMARY KEY,
				event_type INT NOT NULL,
				key TEXT NOT NULL,
				value TEXT
			);
	`
	_, err := p.db.Exec(query)
	return err
}

func (p *PostgresTransactionLogger) Run() {
	events := make(chan Event, 16)
	p.events = events

	errors := make(chan error, 1)
	p.errors = errors

	go func() {
		query := `
				INSERT INTO transactions (event_type,key,value) VALUES($1,$2,$3)
		`

		for e := range events {
			_, err := p.db.Exec(
				query,
				e.EventType, e.Key, e.Value,
			)
			if err != nil {
				errors <- err
			}
		}
	}()
}

func (p *PostgresTransactionLogger) ReadEvents() (<-chan Event, <-chan error) {
	outEvent := make(chan Event)
	outError := make(chan error, 1)

	go func() {
		defer close(outError)
		defer close(outEvent)

		query := `SELECT sequence,event_type,key,value FROM transactions ORDER BY sequence`

		rows, err := p.db.Query(query)

		if err != nil {
			outError <- fmt.Errorf("sql query error: %w", err)
		}
		defer rows.Close()
		e := Event{}
		for rows.Next() {
			err = rows.Scan(
				&e.Sequence, &e.EventType, &e.Key, &e.Value,
			)
			if err != nil {
				outError <- fmt.Errorf("error reading row: %w", err)
				return
			}
			outEvent <- e
		}
		err = rows.Err()
		if err != nil {
			outError <- fmt.Errorf("transaction log read failure: %w", err)
		}
	}()
	return outEvent, outError
}
