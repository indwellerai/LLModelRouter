package main

import (
	"encoding/json"
	"net/http"
	"strings"
	"unicode"
	"unicode/utf8"
)

// The person behind a shared key. Open WebUI, for example,
// uses one key for everyone; with ENABLE_FORWARD_USER_INFO_HEADERS it sends
// who asked. Recorded as Record.EndUser and totalled per day (Usage page,
// "By person"); it changes nothing about routing, limits or quotas, which
// stay the key's.

// endUserHeaders are read in order; the first one set wins.
var endUserHeaders = []string{
	"X-User",
	"X-OpenWebUI-User-Email",
	"X-OpenWebUI-User-Name",
	"X-OpenWebUI-User-Id",
}

// maxEndUser bounds an end user's name, in bytes.
const maxEndUser = 128

// endUserOf names the request's end user: the first of endUserHeaders, else
// the body's OpenAI "user" field, cleaned (control characters removed, cut
// at maxEndUser on a character boundary). "" when none is sent.
func endUserOf(r *http.Request, req map[string]json.RawMessage) string {
	if r != nil {
		for _, h := range endUserHeaders {
			if v := cleanEndUser(r.Header.Get(h)); v != "" {
				return v
			}
		}
	}
	if raw, ok := req["user"]; ok {
		var v string
		if json.Unmarshal(raw, &v) == nil {
			return cleanEndUser(v)
		}
	}
	return ""
}

func cleanEndUser(v string) string {
	v = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == utf8.RuneError {
			return -1
		}
		return r
	}, v)
	v = strings.TrimSpace(v)
	for len(v) > maxEndUser {
		_, size := utf8.DecodeLastRuneInString(v)
		v = v[:len(v)-size]
	}
	return v
}
