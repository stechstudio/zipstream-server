package protocol

import (
	"strings"
	"testing"
)

func TestDecode(t *testing.T) {
	bigData := `"` + strings.Repeat("QUFB", MaxData/3+1) + `"` // just over MaxData once decoded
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

func TestDecodeTargets(t *testing.T) {
	l, err := Decode([]byte(`{"v":1,"key":"a","files":[],
		"cache":{"path":"/a/b.zip"},
		"save":{"url":"https://x/y?sig=1","headers":{"Content-Type":"application/zip"},"max_size":5}}`))
	if err != nil {
		t.Fatal(err)
	}
	if l.Cache == nil || l.Cache.Path != "/a/b.zip" || l.Cache.URL != "" {
		t.Errorf("cache = %+v", l.Cache)
	}
	if l.Save == nil || l.Save.URL != "https://x/y?sig=1" || l.Save.Headers["Content-Type"] != "application/zip" || l.Save.MaxSize == nil || *l.Save.MaxSize != 5 {
		t.Errorf("save = %+v", l.Save)
	}
	if l, _ := Decode([]byte(`{"v":1,"key":"a","files":[]}`)); l.Cache != nil || l.Save != nil {
		t.Errorf("targets set without fields: %+v %+v", l.Cache, l.Save)
	}
}

func TestDecodeTargetRefusals(t *testing.T) {
	cases := []struct{ name, target, code string }{
		{"both", `{"path":"/a.zip","url":"https://x/a"}`, CodeInvalid},
		{"neither", `{"max_size":5}`, CodeInvalid},
		{"relative path", `{"path":"a.zip"}`, CodeInvalid},
		{"ftp url", `{"url":"ftp://x/a"}`, CodeInvalid},
		{"negative max", `{"path":"/a.zip","max_size":-1}`, CodeInvalid},
		{"unknown field", `{"path":"/a.zip","bucket":"b"}`, CodeUnknownField},
	}
	for _, c := range cases {
		for _, field := range []string{"cache", "save"} {
			_, err := Decode([]byte(`{"v":1,"key":"a","files":[],"` + field + `":` + c.target + `}`))
			if err == nil || err.Code != c.code {
				t.Errorf("%s %s: got %v, want %s", field, c.name, err, c.code)
			}
		}
	}
}

func TestTargetTooLarge(t *testing.T) {
	ten := int64(10)
	if msg := (Target{MaxSize: &ten}).TooLarge(11); msg == nil || *msg != "zip is 11 bytes; the target allows 10" {
		t.Errorf("11 > 10: %v", msg)
	}
	if msg := (Target{MaxSize: &ten}).TooLarge(10); msg != nil {
		t.Errorf("10 fits: %s", *msg)
	}
	if msg := (Target{}).TooLarge(1 << 40); msg != nil {
		t.Errorf("no max: %s", *msg)
	}
}
