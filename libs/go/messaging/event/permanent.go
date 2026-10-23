package event

import (
	"errors"

	"google.golang.org/protobuf/proto"
)

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Permanent marks err as permanent: the consumer dead-letters the record without retrying (ADR-0036).
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent reports whether err, or an error it wraps, was marked with Permanent or is a Protobuf
// parse error.
func IsPermanent(err error) bool {
	var p *permanentError
	return errors.As(err, &p) || errors.Is(err, proto.Error)
}

// Cause returns err without a top-level Permanent marker.
func Cause(err error) error {
	if p, ok := err.(*permanentError); ok {
		return p.err
	}
	return err
}
