package signer

import (
	"testing"
	"time"
)

func TestSignAndVerify(t *testing.T) {
	secret := "test-secret-key"
	method := "POST"
	path := "/api/v1/upstream/orders"
	ts := int64(1766476800)
	body := []byte(`{"sku_id":1,"quantity":1}`)

	sig := Sign(secret, method, path, ts, body)
	if len(sig) != 64 {
		t.Fatalf("expected 64 hex chars, got %d (%q)", len(sig), sig)
	}
	if !Verify(secret, method, path, sig, ts, body) {
		t.Fatal("expected signature verification to succeed")
	}
	if Verify("wrong-secret", method, path, sig, ts, body) {
		t.Fatal("expected wrong secret to fail")
	}
	if Verify(secret, "GET", path, sig, ts, body) {
		t.Fatal("expected wrong method to fail")
	}
	if Verify(secret, method, "/api/v1/upstream/ping", sig, ts, body) {
		t.Fatal("expected wrong path to fail")
	}
	if Verify(secret, method, path, sig, ts+1, body) {
		t.Fatal("expected wrong timestamp to fail")
	}
	if Verify(secret, method, path, sig, ts, []byte(`{"sku_id":2,"quantity":1}`)) {
		t.Fatal("expected modified body to fail")
	}
}

func TestSignEmptyBodyMatchesMD5OfEmptyString(t *testing.T) {
	// Empty body MD5 is d41d8cd98f00b204e9800998ecf8427e
	sigNil := Sign("sec", "POST", "/api/v1/upstream/ping", 1700000000, nil)
	sigEmpty := Sign("sec", "POST", "/api/v1/upstream/ping", 1700000000, []byte{})
	if sigNil != sigEmpty {
		t.Fatalf("expected nil and empty body signatures to match: %s vs %s", sigNil, sigEmpty)
	}
}

func TestTimestampSkew(t *testing.T) {
	now := time.Unix(1700000100, 0)
	if !IsTimestampValid(1700000100, now) {
		t.Fatal("exact timestamp should be valid")
	}
	if !IsTimestampValid(1700000160, now) {
		t.Fatal("+60s timestamp should be valid")
	}
	if !IsTimestampValid(1700000040, now) {
		t.Fatal("-60s timestamp should be valid")
	}
	if IsTimestampValid(1700000161, now) {
		t.Fatal("+61s timestamp should be invalid")
	}
	if IsTimestampValid(1700000039, now) {
		t.Fatal("-61s timestamp should be invalid")
	}
}
