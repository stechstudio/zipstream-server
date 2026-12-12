// Package zip writes store-only zip archives whose exact size is known up front.
package zip

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"sync"
	"time"
)

// Entry is one file or directory in the archive. Names are written as given.
type Entry struct {
	Name    string
	Size    int64
	Comment string
	Dir     bool
}

// Opener opens the body of entry i. It is never called for directories.
type Opener func(ctx context.Context, i int) (io.ReadCloser, error)

const (
	u32max        = 0xFFFFFFFF
	u16max        = 0xFFFF
	localLen      = 30
	centralLen    = 46
	eocdLen       = 22
	zip64EocdLen  = 56
	zip64LocLen   = 20
	zip64LocalExt = 20              // id, size, usize, csize
	flags         = 0x0008 | 0x0800 // data descriptor, UTF-8 names
)

var bufPool = sync.Pool{New: func() any { b := make([]byte, 256<<10); return &b }}

func big(size int64) bool { return size >= u32max }

func descriptorLen(z64 bool) int64 {
	if z64 {
		return 24
	}
	return 16
}

// centralExtLen is the length of an entry's central Zip64 field, which holds
// only the values too big for their 32-bit slot.
func centralExtLen(size, off int64) int64 {
	var n int64
	if big(size) {
		n += 2 // uncompressed and compressed size
	}
	if big(off) {
		n++
	}
	if n == 0 {
		return 0
	}
	return 4 + 8*n
}

// layout returns each entry's local header offset, the central directory
// offset and size, and whether the zip needs Zip64. Readers disagree on when a
// data descriptor holds 64-bit sizes: the appnote says when the local header
// has a Zip64 field, libzip 1.12 says whenever the zip has a Zip64 end record.
// So a Zip64 zip gives every entry both, which satisfies either reading.
func layout(files []Entry) (offsets []int64, cdOff, cdSize int64, z64 bool) {
	offsets, cdOff, cdSize = place(files, false)
	if needZip64End(len(files), cdOff, cdSize) {
		offsets, cdOff, cdSize = place(files, true)
		z64 = true
	}
	return
}

func place(files []Entry, z64 bool) (offsets []int64, cdOff, cdSize int64) {
	offsets = make([]int64, len(files))
	var off int64
	for i, f := range files {
		offsets[i] = off
		off += localLen + int64(len(f.Name)) + f.Size + descriptorLen(z64)
		if z64 {
			off += zip64LocalExt
		}
	}
	cdOff = off
	for i, f := range files {
		cdSize += centralLen + int64(len(f.Name)) + int64(len(f.Comment)) + centralExtLen(f.Size, offsets[i])
	}
	return
}

func needZip64End(n int, cdOff, cdSize int64) bool {
	return n >= u16max || big(cdOff) || big(cdSize)
}

// PredictSize returns the exact byte length Stream will write.
func PredictSize(files []Entry, comment string) int64 {
	_, cdOff, cdSize, z64 := layout(files)
	total := cdOff + cdSize + eocdLen + int64(len(comment))
	if z64 {
		total += zip64EocdLen + zip64LocLen
	}
	return total
}

// Prefetch opens upcoming files shortly before they are needed, hiding the
// per-file round trip to S3. File j is opened once the bytes still to stream
// before it (the rest of the current file plus files in between) fit in
// Budget, and at most Depth files ahead. Opening files much earlier stalls
// their connections and makes throughput worse, so keep Budget a few MB.
type Prefetch struct {
	Depth  int
	Budget int64
}

// Stream writes a store-mode zip of entries to w in order, opening each
// file's body with open. Directories get no body.
func Stream(ctx context.Context, w io.Writer, files []Entry, comment string, open Opener, pf Prefetch) error {
	op := &opener{ctx: ctx, files: files, open: open, pf: pf, futures: make([]chan opened, len(files))}
	defer op.closeUnused()
	offsets, cdOff, cdSize, z64 := layout(files)
	dosTime, dosDate := dosDateTime(time.Now())
	crcs := make([]uint32, len(files))
	bp := bufPool.Get().(*[]byte)
	defer bufPool.Put(bp)

	for i, f := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := writeLocal(w, f.Name, z64, dosTime, dosDate); err != nil {
			return err
		}
		body, err := op.get(i)
		if err != nil {
			return fmt.Errorf("open %s: %w", f.Name, err)
		}
		h := crc32.NewIEEE()
		var src io.Reader = body
		if pf.Depth > 0 {
			src = &progressReader{r: body, remaining: f.Size, onRead: func(rem int64) { op.advance(i, rem) }}
		}
		n, err := io.CopyBuffer(w, io.TeeReader(src, h), *bp)
		body.Close()
		if err != nil {
			return fmt.Errorf("copy %s: %w", f.Name, err)
		}
		if n != f.Size {
			return fmt.Errorf("%s: got %d bytes, expected %d", f.Name, n, f.Size)
		}
		crcs[i] = h.Sum32()
		if err := writeDescriptor(w, crcs[i], f.Size, z64); err != nil {
			return err
		}
	}
	for i, f := range files {
		if err := writeCentral(w, f, offsets[i], crcs[i], z64, dosTime, dosDate); err != nil {
			return err
		}
	}
	return writeEnd(w, len(files), cdOff, cdSize, z64, comment)
}

func writeLocal(w io.Writer, name string, z64 bool, t, d uint16) error {
	b := le{}
	b.u32(0x04034b50)
	b.u16(version(z64))
	b.u16(flags)
	b.u16(0) // store
	b.u16(t)
	b.u16(d)
	b.u32(0) // crc in descriptor
	if z64 {
		b.u32(u32max)
		b.u32(u32max)
	} else {
		b.u32(0)
		b.u32(0)
	}
	b.u16(uint16(len(name)))
	if z64 {
		b.u16(zip64LocalExt)
	} else {
		b.u16(0)
	}
	b.str(name)
	if z64 {
		b.u16(0x0001)
		b.u16(16)
		b.u64(0)
		b.u64(0)
	}
	_, err := w.Write(b)
	return err
}

func writeDescriptor(w io.Writer, crc uint32, size int64, z64 bool) error {
	b := le{}
	b.u32(0x08074b50)
	b.u32(crc)
	if z64 {
		b.u64(uint64(size))
		b.u64(uint64(size))
	} else {
		b.u32(uint32(size))
		b.u32(uint32(size))
	}
	_, err := w.Write(b)
	return err
}

func writeCentral(w io.Writer, f Entry, off int64, crc uint32, z64 bool, t, d uint16) error {
	name, size := f.Name, f.Size
	ext := centralExtLen(size, off)
	b := le{}
	b.u32(0x02014b50)
	b.u16(3<<8 | 45) // made by unix, 4.5
	b.u16(version(z64))
	b.u16(flags)
	b.u16(0)
	b.u16(t)
	b.u16(d)
	b.u32(crc)
	if big(size) {
		b.u32(u32max)
		b.u32(u32max)
	} else {
		b.u32(uint32(size))
		b.u32(uint32(size))
	}
	b.u16(uint16(len(name)))
	b.u16(uint16(ext))
	b.u16(uint16(len(f.Comment)))
	b.u16(0) // disk
	b.u16(0) // internal attrs
	if f.Dir {
		b.u32(0o40755<<16 | 0x10)
	} else {
		b.u32(0o100644 << 16)
	}
	if big(off) {
		b.u32(u32max)
	} else {
		b.u32(uint32(off))
	}
	b.str(name)
	if ext > 0 {
		b.u16(0x0001)
		b.u16(uint16(ext - 4))
		if big(size) {
			b.u64(uint64(size))
			b.u64(uint64(size))
		}
		if big(off) {
			b.u64(uint64(off))
		}
	}
	b.str(f.Comment)
	_, err := w.Write(b)
	return err
}

func writeEnd(w io.Writer, n int, cdOff, cdSize int64, z64 bool, comment string) error {
	b := le{}
	if z64 {
		b.u32(0x06064b50)
		b.u64(zip64EocdLen - 12)
		b.u16(3<<8 | 45)
		b.u16(45)
		b.u32(0)
		b.u32(0)
		b.u64(uint64(n))
		b.u64(uint64(n))
		b.u64(uint64(cdSize))
		b.u64(uint64(cdOff))
		b.u32(0x07064b50)
		b.u32(0)
		b.u64(uint64(cdOff + cdSize))
		b.u32(1)
	}
	b.u32(0x06054b50)
	b.u16(0)
	b.u16(0)
	b.u16(uint16(min(n, u16max)))
	b.u16(uint16(min(n, u16max)))
	b.u32(uint32(min(cdSize, u32max)))
	b.u32(uint32(min(cdOff, u32max)))
	b.u16(uint16(len(comment)))
	b.str(comment)
	_, err := w.Write(b)
	return err
}

func version(z64 bool) uint16 {
	if z64 {
		return 45
	}
	return 20
}

func dosDateTime(t time.Time) (uint16, uint16) {
	return uint16(t.Hour()<<11 | t.Minute()<<5 | t.Second()/2),
		uint16((t.Year()-1980)<<9 | int(t.Month())<<5 | t.Day())
}

type le []byte

func (b *le) u16(v uint16) { *b = binary.LittleEndian.AppendUint16(*b, v) }
func (b *le) u32(v uint32) { *b = binary.LittleEndian.AppendUint32(*b, v) }
func (b *le) u64(v uint64) { *b = binary.LittleEndian.AppendUint64(*b, v) }
func (b *le) str(s string) { *b = append(*b, s...) }

type opened struct {
	body io.ReadCloser
	err  error
}

type opener struct {
	ctx      context.Context
	files    []Entry
	open     Opener
	pf       Prefetch
	futures  []chan opened
	started  int // files [0, started) have a fetch in flight or done
	consumed int // files [0, consumed) were handed out
}

func (o *opener) start(j int) {
	ch := make(chan opened, 1)
	o.futures[j] = ch
	if o.files[j].Dir {
		ch <- opened{io.NopCloser(eofReader{}), nil}
	} else {
		go func() {
			b, err := o.open(o.ctx, j)
			ch <- opened{b, err}
		}()
	}
	o.started = j + 1
}

// get returns file i's body, starting it (and any lookahead) if needed.
func (o *opener) get(i int) (io.ReadCloser, error) {
	for o.started <= i {
		o.start(o.started)
	}
	o.consumed = i + 1
	o.advance(i, o.files[i].Size)
	r := <-o.futures[i]
	return r.body, r.err
}

// advance starts upcoming files whose preceding bytes fit in the budget,
// given remaining bytes left in file i.
func (o *opener) advance(i int, remaining int64) {
	if o.pf.Depth <= 0 {
		return
	}
	ahead := remaining
	for j := i + 1; j < o.started; j++ {
		ahead += o.files[j].Size
	}
	for o.started < len(o.files) && o.started-i <= o.pf.Depth && ahead <= o.pf.Budget {
		o.start(o.started)
		ahead += o.files[o.started-1].Size
	}
}

type eofReader struct{}

func (eofReader) Read([]byte) (int, error) { return 0, io.EOF }

type progressReader struct {
	r         io.Reader
	remaining int64
	onRead    func(remaining int64)
}

func (p *progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	p.remaining -= int64(n)
	p.onRead(p.remaining)
	return n, err
}

// closeUnused closes bodies that were prefetched but never streamed.
func (o *opener) closeUnused() {
	for j := o.consumed; j < o.started; j++ {
		go func(ch chan opened) {
			if r := <-ch; r.body != nil {
				r.body.Close()
			}
		}(o.futures[j])
	}
}
