package redact

import (
	"net/url"
	"strings"
)

// MaskCardCode masks a card code for safe logging/display, preserving prefix and last 4 characters.
// Example: "PER-ABCD-EFGH-JKLM" -> "PER-****-****-JKLM".
func MaskCardCode(code string) string {
	code = strings.TrimSpace(code)
	if code == "" {
		return ""
	}
	parts := strings.Split(code, "-")
	if len(parts) >= 3 {
		masked := make([]string, len(parts))
		masked[0] = parts[0]
		for i := 1; i < len(parts)-1; i++ {
			masked[i] = "****"
		}
		masked[len(parts)-1] = parts[len(parts)-1]
		return strings.Join(masked, "-")
	}
	if len(code) <= 6 {
		return "****"
	}
	return code[:2] + "****" + code[len(code)-4:]
}

// MaskLink removes query parameters, fragments, and sensitive path segments from a verification URL
// so long KYC verification links are never exposed in logs or unprivileged APIs.
func MaskLink(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "[redacted-link]"
	}
	return u.Scheme + "://" + u.Host + "/…"
}

// MaskSecret completely masks an API key, password, or token, showing at most a tiny non-sensitive marker.
func MaskSecret(secret string) string {
	secret = strings.TrimSpace(secret)
	if secret == "" {
		return ""
	}
	return "[REDACTED]"
}

// MaskEmail masks an email address like "customer@example.com" -> "c***@example.com".
func MaskEmail(email string) string {
	email = strings.TrimSpace(email)
	if email == "" {
		return ""
	}
	at := strings.IndexByte(email, '@')
	if at <= 0 {
		if len(email) <= 2 {
			return "***"
		}
		return email[:1] + "***"
	}
	local := email[:at]
	domain := email[at:]
	if len(local) <= 1 {
		return "*" + domain
	}
	return local[:1] + "***" + domain
}
