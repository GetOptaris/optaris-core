package idgen

import (
	"strings"
	"testing"
)

func TestNewRequestID(t *testing.T) {
	id := NewRequestID()
	if !strings.HasPrefix(id, "req_") {
		t.Fatalf("NewRequestID() = %q, want req_ prefix", id)
	}
	if len(id) <= len("req_") {
		t.Fatalf("NewRequestID() = %q, random segment is empty", id)
	}
	if NewRequestID() == NewRequestID() {
		t.Fatal("two consecutive NewRequestID calls should not be equal")
	}
}
