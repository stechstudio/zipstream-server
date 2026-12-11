package server

import "testing"

func TestDispositionMatchesPHP(t *testing.T) {
	cases := map[string]string{
		"Föö bar (1).zip":     "attachment; filename*=UTF-8''F%C3%B6%C3%B6%20bar%20%281%29.zip",
		` "q'uo\te;d"` + "\n": "attachment; filename*=UTF-8''quoted",
		"a-b_c.d~e.zip":       "attachment; filename*=UTF-8''a-b_c.d~e.zip",
	}
	for in, want := range cases {
		if got := ContentDisposition(in); got != want {
			t.Errorf("%q: got %q, want %q", in, got, want)
		}
	}
}
