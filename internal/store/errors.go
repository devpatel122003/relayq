package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"

	"github.com/lib/pq"
)

var (
	// ErrNotFound means no job has that ID.
	ErrNotFound = errors.New("not found")
	// ErrConflict means the queue/key exists with a different payload.
	ErrConflict = errors.New("idempotency key reused with a different payload")
	// ErrLeaseLost means the token no longer owns the job (expired, reaped or
	// reassigned). Nothing was written.
	ErrLeaseLost = errors.New("lease lost: token no longer owns this job")
	// ErrNoJob means no job was due.
	ErrNoJob = errors.New("no job due")
	// ErrFinished means the job is already in a terminal state.
	ErrFinished = errors.New("job already finished")
	// ErrNotDead means redrive was asked for a job that is not dead.
	ErrNotDead = errors.New("job is not dead")
)

// IsTransient reports whether err is a connection-level or retryable database
// error that callers should back off and retry rather than crash on.
func IsTransient(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, driver.ErrBadConn) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return true
	}
	var pe *pq.Error
	if errors.As(err, &pe) {
		switch {
		case pe.Code.Class() == "08", // connection exception
			pe.Code == "57P01", pe.Code == "57P02", pe.Code == "57P03", // shutdown, crash, cannot connect now
			pe.Code == "40001", pe.Code == "40P01", // serialization, deadlock
			pe.Code == "53300": // too many connections
			return true
		}
		return false
	}
	// lib/pq reports some socket failures as plain strings.
	msg := err.Error()
	return strings.Contains(msg, "connection refused") || strings.Contains(msg, "bad connection") ||
		strings.Contains(msg, "connection reset") || strings.Contains(msg, "the database system is")
}
