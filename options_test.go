package websocket

import (
	"errors"
	"testing"
	"time"
)

func TestOptionsValidate(t *testing.T) {
	cases := []struct {
		name    string
		o       interface{ validate() error }
		wantErr bool
	}{
		{"read nil", (*ReadOptions)(nil), false},
		{"read empty", &ReadOptions{}, false},
		{"read interval and timeout", &ReadOptions{KeepaliveInterval: time.Second, KeepaliveTimeout: time.Second}, false},
		{"read soft keepalive (interval, no timeout)", &ReadOptions{KeepaliveInterval: time.Second}, false},
		{"read message timeout only", &ReadOptions{MessageTimeout: time.Second}, false},
		{"read timeout without interval", &ReadOptions{KeepaliveTimeout: time.Second}, true},
		{"read negative idle timeout", &ReadOptions{IdleTimeout: -1}, true},
		{"read negative keepalive interval", &ReadOptions{KeepaliveInterval: -1}, true},
		{"read negative keepalive timeout", &ReadOptions{KeepaliveTimeout: -1}, true},
		{"read negative message timeout", &ReadOptions{MessageTimeout: -1}, true},
		{"write nil", (*WriteOptions)(nil), false},
		{"write empty", &WriteOptions{}, false},
		{"write message timeout only", &WriteOptions{MessageTimeout: time.Second}, false},
		{"write negative message timeout", &WriteOptions{MessageTimeout: -1}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.o.validate()
			if (err != nil) != tc.wantErr || err != nil && !errors.Is(err, ErrInvalidArgument) {
				t.Errorf("validate() = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}
}
