package protocol

import (
	"strings"
	"testing"
)

func TestDecode(t *testing.T) {
	bigData := `"` + strings.Repeat("QUFB", 349526) + `"` // 1048578 bytes decoded
	cases := []struct {
		name, body, code string
	}{
		{"unknown field", `{"v":1,"key":"a","files":[],"nope":1}`, CodeUnknownField},
		{"unknown file field", `{"v":1,"key":"a","files":[{"name":"a","data":"","x":1}]}`, CodeUnknownField},
		{"version 2", `{"v":2,"key":"a","files":[],"target":{}}`, CodeUnsupportedVersion},
		{"missing version", `{"key":"a","files":[]}`, CodeUnsupportedVersion},
		{"no key", `{"v":1,"files":[]}`, CodeInvalid},
		{"no name", `{"v":1,"key":"a","files":[{"data":"YQ=="}]}`, CodeInvalid},
		{"no source", `{"v":1,"key":"a","files":[{"name":"a"}]}`, CodeInvalid},
		{"two sources", `{"v":1,"key":"a","files":[{"name":"a","url":"http://x","path":"/x"}]}`, CodeInvalid},
		{"duplicate file", `{"v":1,"key":"a","files":[{"name":"a","data":""},{"name":"a","data":""}]}`, CodeDuplicateName},
		{"duplicate dir", `{"v":1,"key":"a","files":[{"name":"d/","data":""}],"directories":["d/"]}`, CodeDuplicateName},
		{"too large", `{"v":1,"key":"a","files":[{"name":"a","data":` + bigData + `}]}`, CodeTooLarge},
		{"long name", `{"v":1,"key":"a","files":[{"name":"` + strings.Repeat("n", 65536) + `","data":""}]}`, CodeInvalid},
		{"bad json", `{"v":1,`, CodeInvalid},
	}
	for _, c := range cases {
		_, err := Decode([]byte(c.body))
		if err == nil || err.Code != c.code || err.Status != 422 {
			t.Errorf("%s: got %v, want %s", c.name, err, c.code)
		}
	}
}

func TestDecodeValid(t *testing.T) {
	l, err := Decode([]byte(`{"v":1,"key":"app1","comment":"zc","files":[
		{"name":"a.txt","size":5,"url":"https://x/a","comment":"c"},
		{"name":"b.txt","path":"/srv/b.txt"},
		{"name":"c.txt","data":"aGVsbG8="}],
		"directories":["empty"],"callback":"https://app/cb"}`))
	if err != nil {
		t.Fatal(err)
	}
	if l.Name != "download.zip" || l.Key != "app1" || l.Comment != "zc" || l.Callback != "https://app/cb" {
		t.Fatalf("list %+v", l)
	}
	if *l.Files[0].Size != 5 || l.Files[0].URL != "https://x/a" || l.Files[0].Comment != "c" {
		t.Fatalf("file 0 %+v", l.Files[0])
	}
	if l.Files[1].Size != nil || l.Files[1].Path != "/srv/b.txt" {
		t.Fatalf("file 1 %+v", l.Files[1])
	}
	if string(l.Files[2].Data) != "hello" || !l.Files[2].HasData {
		t.Fatalf("file 2 %+v", l.Files[2])
	}
	if l.Directories[0] != "empty/" {
		t.Fatalf("dir %q", l.Directories[0])
	}
}

func TestEmptyDataIsASource(t *testing.T) {
	l, err := Decode([]byte(`{"v":1,"key":"a","files":[{"name":"e.txt","data":""}]}`))
	if err != nil || !l.Files[0].HasData || len(l.Files[0].Data) != 0 {
		t.Fatalf("got %+v %v", l, err)
	}
}

func TestKeyOf(t *testing.T) {
	k, err := KeyOf([]byte(`{"v":1,"key":"app1","whatever":true}`))
	if err != nil || k != "app1" {
		t.Fatalf("got %q %v", k, err)
	}
}
