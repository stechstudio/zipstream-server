package protocol

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"time"
)

// Header names and the allowed clock skew.
const (
	HeaderTimestamp = "X-Zipstream-Timestamp"
	HeaderSignature = "X-Zipstream-Signature"
	MaxSkew         = 300 * time.Second
)

// Sign returns hex HMAC-SHA256 of timestamp + "." + body.
func Sign(secret []byte, ts int64, body []byte) string {
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(strconv.FormatInt(ts, 10)))
	m.Write([]byte("."))
	m.Write(body)
	return hex.EncodeToString(m.Sum(nil))
}

// Verify checks a signature and that its timestamp is within MaxSkew of now.
func Verify(secret []byte, tsHeader, sig string, body []byte, now time.Time) *Error {
	ts, err := strconv.ParseInt(tsHeader, 10, 64)
	if err != nil {
		return &Error{Status: 401, Code: CodeExpired, Message: "missing or bad timestamp"}
	}
	if skew := now.Sub(time.Unix(ts, 0)); skew > MaxSkew || skew < -MaxSkew {
		return &Error{Status: 401, Code: CodeExpired, Message: "timestamp outside the allowed window"}
	}
	if !hmac.Equal([]byte(Sign(secret, ts, body)), []byte(sig)) {
		return &Error{Status: 401, Code: CodeBadSignature, Message: "signature does not match"}
	}
	return nil
}
