// Package protocol defines the version 1 hand-off protocol: the file list a
// Laravel app sends, the reply, the completion callback, and their signing.
package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

const Version = 1

// Limits from the spec.
const (
	MaxData     = 1 << 20 // all inline data in one list, decoded
	maxFieldLen = 0xFFFF  // zip names and comments are 16-bit lengths
)

// Error codes, as the spec spells them.
const (
	CodeBadSignature       = "bad_signature"
	CodeExpired            = "expired"
	CodeUnknownKey         = "unknown_key"
	CodeUnsupportedVersion = "unsupported_version"
	CodeUnknownField       = "unknown_field"
	CodeBadPath            = "bad_path"
	CodeDuplicateName      = "duplicate_name"
	CodeTooLarge           = "too_large"
	CodeSizeUnknown        = "size_unknown"
	CodeServerError        = "server_error"
	CodeInvalid            = "invalid"
)

// Error is a refusal sent back to the app as {"error": Code, "message": Message}.
type Error struct {
	Status  int
	Code    string
	Message string
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

func invalid(code, format string, args ...any) *Error {
	return &Error{Status: 422, Code: code, Message: fmt.Sprintf(format, args...)}
}

// File is one file in the list. Exactly one of URL, Path or Data is the source.
type File struct {
	Name    string `json:"name"`
	Size    *int64 `json:"size,omitempty"`
	URL     string `json:"url,omitempty"`
	Path    string `json:"path,omitempty"`
	Data    []byte `json:"data,omitempty"`
	Comment string `json:"comment,omitempty"`
	// HasData is true when the list carried a data field, even an empty one.
	HasData bool `json:"-"`
}

// List is the zip an app asks for.
type List struct {
	V           int      `json:"v"`
	Key         string   `json:"key"`
	Name        string   `json:"name"`
	Comment     string   `json:"comment"`
	Files       []File   `json:"files"`
	Directories []string `json:"directories"`
	Callback    string   `json:"callback"`
}

// Reply answers a successful POST /zips. Sizes follow the list's file order.
type Reply struct {
	ID    string  `json:"id"`
	Size  int64   `json:"size"`
	Sizes []int64 `json:"sizes"`
}

// Callback reports how a download ended: completed, failed or cancelled.
type Callback struct {
	ID     string  `json:"id"`
	Status string  `json:"status"`
	Bytes  int64   `json:"bytes"`
	Error  *string `json:"error"`
}

const (
	StatusCompleted = "completed"
	StatusFailed    = "failed"
	StatusCancelled = "cancelled"
)

// KeyOf reads only the app key, so the right secret can be picked before
// the signature is checked.
func KeyOf(body []byte) (string, error) {
	var k struct {
		Key string `json:"key"`
	}
	err := json.Unmarshal(body, &k)
	return k.Key, err
}

// Decode parses and checks a list. Directory names get a trailing slash.
func Decode(body []byte) (List, *Error) {
	var head struct {
		V int `json:"v"`
	}
	if err := json.Unmarshal(body, &head); err != nil {
		return List{}, invalid(CodeInvalid, "bad json: %v", err)
	}
	if head.V != Version {
		return List{}, invalid(CodeUnsupportedVersion, "version %d not supported; this server speaks %d", head.V, Version)
	}

	var l List
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&l); err != nil {
		if strings.HasPrefix(err.Error(), "json: unknown field") {
			return List{}, invalid(CodeUnknownField, "%v", err)
		}
		return List{}, invalid(CodeInvalid, "bad json: %v", err)
	}
	if l.Key == "" {
		return List{}, invalid(CodeInvalid, "key is required")
	}
	if l.Name == "" {
		l.Name = "download.zip"
	}
	if len(l.Comment) > maxFieldLen {
		return List{}, invalid(CodeInvalid, "zip comment too long")
	}

	seen := map[string]bool{}
	var data int
	for i := range l.Files {
		f := &l.Files[i]
		f.HasData = f.Data != nil
		if f.Name == "" {
			return List{}, invalid(CodeInvalid, "file %d has no name", i)
		}
		if len(f.Name) > maxFieldLen || len(f.Comment) > maxFieldLen {
			return List{}, invalid(CodeInvalid, "file %d: name or comment too long", i)
		}
		sources := 0
		for _, set := range []bool{f.URL != "", f.Path != "", f.HasData} {
			if set {
				sources++
			}
		}
		if sources != 1 {
			return List{}, invalid(CodeInvalid, "%s: needs exactly one of url, path or data", f.Name)
		}
		if f.Size != nil && *f.Size < 0 {
			return List{}, invalid(CodeInvalid, "%s: negative size", f.Name)
		}
		if seen[f.Name] {
			return List{}, invalid(CodeDuplicateName, "%s appears twice", f.Name)
		}
		seen[f.Name] = true
		data += len(f.Data)
	}
	if data > MaxData {
		return List{}, invalid(CodeTooLarge, "inline data is %d bytes; the limit is %d", data, MaxData)
	}
	for i, d := range l.Directories {
		if !strings.HasSuffix(d, "/") {
			d += "/"
		}
		if d == "/" || len(d) > maxFieldLen {
			return List{}, invalid(CodeInvalid, "bad directory name %q", l.Directories[i])
		}
		if seen[d] {
			return List{}, invalid(CodeDuplicateName, "%s appears twice", d)
		}
		seen[d] = true
		l.Directories[i] = d
	}
	return l, nil
}
