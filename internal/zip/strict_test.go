package zip

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"strings"
	"testing"
)

// checkStrict walks the zip by its central directory and checks every local
// header and data descriptor against it. Readers disagree on when a data
// descriptor holds 64-bit sizes: the appnote says when the local header has a
// Zip64 extra field, and libzip 1.12 says whenever the zip has a Zip64 end
// record. So a zip with that record must give every entry both.
func checkStrict(t *testing.T, r io.ReaderAt, size int64) {
	t.Helper()
	if err := strictErr(r, size); err != nil {
		t.Fatal(err)
	}
}

func strictErr(r io.ReaderAt, size int64) error {
	read := func(off int64, n int) []byte {
		b := make([]byte, n)
		if _, err := r.ReadAt(b, off); err != nil && err != io.EOF {
			panic(err)
		}
		return b
	}
	u16 := binary.LittleEndian.Uint16
	u32 := binary.LittleEndian.Uint32
	u64 := binary.LittleEndian.Uint64

	tailLen := min(size, 1<<16+eocdLen)
	tail := read(size-tailLen, int(tailLen))
	e := bytes.LastIndex(tail, []byte("PK\x05\x06"))
	if e < 0 {
		return fmt.Errorf("no end record")
	}
	n := int64(u16(tail[e+10:]))
	cdSize, cdOff := int64(u32(tail[e+12:])), int64(u32(tail[e+16:]))
	zip64 := e >= zip64LocLen && bytes.Equal(tail[e-zip64LocLen:e-zip64LocLen+4], []byte("PK\x06\x07"))
	if zip64 {
		end := read(int64(u64(tail[e-zip64LocLen+8:])), zip64EocdLen)
		n, cdSize, cdOff = int64(u64(end[32:])), int64(u64(end[40:])), int64(u64(end[48:]))
	}

	cd := read(cdOff, int(cdSize))
	for i, p := int64(0), 0; i < n; i++ {
		c := cd[p:]
		if len(c) < centralLen || u32(c) != 0x02014b50 {
			return fmt.Errorf("entry %d: bad central signature", i)
		}
		need, crc := u16(c[6:]), u32(c[16:])
		csize, usize, off := int64(u32(c[20:])), int64(u32(c[24:])), int64(u32(c[42:]))
		nameLen, extraLen, commentLen := int(u16(c[28:])), int(u16(c[30:])), int(u16(c[32:]))
		name := string(c[46 : 46+nameLen])
		extra := c[46+nameLen : 46+nameLen+extraLen]
		p += 46 + nameLen + extraLen + commentLen

		// The central Zip64 field holds exactly the values marked 0xFFFFFFFF, in order.
		var want []int64
		fields := []*int64{&usize, &csize, &off}
		for _, f := range fields {
			if *f == u32max {
				want = append(want, 0)
			}
		}
		if len(want) > 0 {
			if len(extra) != 4+8*len(want) || u16(extra) != 1 || int(u16(extra[2:])) != 8*len(want) {
				return fmt.Errorf("%s: central Zip64 field is %x, want %d values", name, extra, len(want))
			}
			k := 4
			for _, f := range fields {
				if *f == u32max {
					*f = int64(u64(extra[k:]))
					k += 8
				}
			}
		} else if len(extra) != 0 {
			return fmt.Errorf("%s: unexpected central extra %x", name, extra)
		}

		l := read(off, localLen)
		if u32(l) != 0x04034b50 {
			return fmt.Errorf("%s: bad local signature at %d", name, off)
		}
		lneed, lflags := u16(l[4:]), u16(l[6:])
		lcsize, lusize := u32(l[18:]), u32(l[22:])
		lnameLen, lextraLen := int(u16(l[26:])), int(u16(l[28:]))
		lextra := read(off+localLen+int64(lnameLen), lextraLen)
		if lneed > need {
			return fmt.Errorf("%s: local needs version %d, central %d", name, lneed, need)
		}
		hasZip64 := lextraLen == 20 && u16(lextra) == 1 && u16(lextra[2:]) == 16
		if lextraLen != 0 && !hasZip64 {
			return fmt.Errorf("%s: unexpected local extra %x", name, lextra)
		}
		if hasZip64 != zip64 {
			return fmt.Errorf("%s: local Zip64 field %v, zip has Zip64 end record %v", name, hasZip64, zip64)
		}
		if hasZip64 && (lcsize != u32max || lusize != u32max || lneed < 45) {
			return fmt.Errorf("%s: local header with Zip64 field must mark both sizes and need 4.5", name)
		}
		if lflags&0x8 == 0 {
			continue
		}
		d := read(off+localLen+int64(lnameLen)+int64(lextraLen)+csize, 24)
		if u32(d) != 0x08074b50 || u32(d[4:]) != crc {
			return fmt.Errorf("%s: bad data descriptor", name)
		}
		var dc, du int64
		if zip64 {
			dc, du = int64(u64(d[8:])), int64(u64(d[16:]))
		} else {
			dc, du = int64(u32(d[8:])), int64(u32(d[12:]))
		}
		if dc != csize || du != usize {
			return fmt.Errorf("%s: data descriptor sizes %d/%d, central %d/%d", name, dc, du, csize, usize)
		}
	}
	return nil
}

func TestStrictSmallZipHasNoZip64(t *testing.T) {
	m := map[string][]byte{"a": []byte("hello"), "b": []byte("world!")}
	es, ks := split([]src{file("a", "a.txt", 5), file("b", "dir/b.txt", 6)})
	var buf bytes.Buffer
	if err := Stream(context.Background(), &buf, es, "c", byKey(ks, memFetch(m)), Prefetch{}); err != nil {
		t.Fatal(err)
	}
	checkStrict(t, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
}

// 65535 entries need the Zip64 end record without any file near 4 GB.
func TestManyEntriesGiveEveryEntryZip64Records(t *testing.T) {
	const n = u16max
	ss := make([]src, n)
	m := map[string][]byte{}
	for i := range ss {
		k := fmt.Sprint(i)
		m[k] = []byte(k)
		ss[i] = file(k, "f/"+k+".txt", int64(len(k)))
	}
	es, ks := split(ss)
	var buf bytes.Buffer
	if err := Stream(context.Background(), &buf, es, "", byKey(ks, memFetch(m)), Prefetch{}); err != nil {
		t.Fatal(err)
	}
	if int64(buf.Len()) != PredictSize(es, "") {
		t.Fatalf("size %d, predicted %d", buf.Len(), PredictSize(es, ""))
	}
	checkStrict(t, bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	got := readZip(t, buf.Bytes())
	if len(got) != n || string(got["f/123.txt"]) != "123" {
		t.Fatalf("got %d entries", len(got))
	}
}

func TestStrictLargeFile(t *testing.T) {
	if testing.Short() {
		t.Skip("large")
	}
	const big = 5 << 30
	fetch := func(ctx context.Context, key string) (io.ReadCloser, error) {
		if key == "big" {
			return io.NopCloser(&zeroReader{n: big}), nil
		}
		return io.NopCloser(strings.NewReader(key)), nil
	}
	es, ks := split([]src{file("before", "before.txt", 6), file("big", "big.bin", big), file("after", "after.txt", 5)})
	sw := &sparseWriter{chunks: map[int64][]byte{}}
	if err := Stream(context.Background(), sw, es, "", byKey(ks, fetch), Prefetch{}); err != nil {
		t.Fatal(err)
	}
	if sw.off != PredictSize(es, "") {
		t.Fatalf("size %d, predicted %d", sw.off, PredictSize(es, ""))
	}
	checkStrict(t, sw, sw.off)
}
