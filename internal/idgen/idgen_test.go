package idgen

import (
	"strings"
	"testing"
)

func TestNewRequestID(t *testing.T) {
	id := NewRequestID()
	if !strings.HasPrefix(id, "req_") {
		t.Fatalf("NewRequestID() = %q, want req_ 前缀", id)
	}
	if len(id) <= len("req_") {
		t.Fatalf("NewRequestID() = %q，随机段为空", id)
	}
	if NewRequestID() == NewRequestID() {
		t.Fatal("连续两次 NewRequestID 不应相同")
	}
}
