package server

import (
	"fmt"
	"strings"
)

// ContentDisposition builds the header zipstream-php sends for name, so a
// handed-off download looks the same to the browser.
func ContentDisposition(name string) string {
	safe := strings.NewReplacer(`"`, "", "'", "", `\`, "", ";", "", "\n", "", "\r", "").Replace(name)
	safe = strings.Trim(safe, " \t\n\r\x00\x0B") // PHP trim()
	return "attachment; filename*=UTF-8''" + rawURLEncode(safe)
}

// rawURLEncode matches PHP's rawurlencode (RFC 3986 unreserved kept).
func rawURLEncode(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.' || c == '~' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}
