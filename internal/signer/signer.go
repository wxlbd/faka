package signer

import (
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

const (
	// HeaderAPIKey is the Dujiao-Next upstream API key request header.
	HeaderAPIKey = "Dujiao-Next-Api-Key"
	// HeaderTimestamp is the Dujiao-Next Unix second timestamp request header.
	HeaderTimestamp = "Dujiao-Next-Timestamp"
	// HeaderSignature is the Dujiao-Next HMAC-SHA256 hex signature header.
	HeaderSignature = "Dujiao-Next-Signature"

	// MaxTimestampSkew is the allowed clock skew in seconds (±60s), matching Dujiao-Next.
	MaxTimestampSkew = 60

	// CallbackSignPath is the fixed path Dujiao-Next verifies incoming callbacks against.
	CallbackSignPath = "/api/v1/upstream/callback"
)

// Sign generates a Dujiao-Next compatible HMAC-SHA256 signature.
// signString = "{METHOD}\n{PATH}\n{TIMESTAMP}\n{MD5(BODY)}"
func Sign(secret, method, path string, timestamp int64, body []byte) string {
	bodyMD5 := md5Hex(body)
	signString := fmt.Sprintf("%s\n%s\n%d\n%s", strings.ToUpper(method), path, timestamp, bodyMD5)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(signString))
	return hex.EncodeToString(mac.Sum(nil))
}

// Verify checks a Dujiao-Next HMAC-SHA256 signature in constant time.
func Verify(secret, method, path, signature string, timestamp int64, body []byte) bool {
	expected := Sign(secret, method, path, timestamp, body)
	return hmac.Equal([]byte(expected), []byte(strings.ToLower(strings.TrimSpace(signature))))
}

// IsTimestampValid returns true if timestamp is within MaxTimestampSkew of now.
func IsTimestampValid(timestamp int64, now time.Time) bool {
	return math.Abs(float64(now.Unix()-timestamp)) <= MaxTimestampSkew
}

// ParseTimestamp parses a base-10 Unix timestamp string.
func ParseTimestamp(s string) (int64, error) {
	return strconv.ParseInt(strings.TrimSpace(s), 10, 64)
}

func md5Hex(data []byte) string {
	h := md5.New()
	h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}
