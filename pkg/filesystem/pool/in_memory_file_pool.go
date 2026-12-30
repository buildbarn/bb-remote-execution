package pool

import (
	"io"

	"github.com/buildbarn/bb-storage/pkg/filesystem"
)

type inMemoryFilePool struct{}

func (inMemoryFilePool) NewFile(holeSource HoleSource, size uint64) (filesystem.FileReadWriter, error) {
	// Files are stored contiguously, so copy the contents of the
	// hole source up front.
	var data []byte
	if size > 0 {
		data = make([]byte, size)
		if _, err := holeSource.ReadAt(data, 0); err != nil {
			return nil, err
		}
	}
	return &inMemoryFile{
		holeSource: holeSource,
		data:       data,
	}, nil
}

type inMemoryFile struct {
	holeSource HoleSource
	data       []byte
}

func (f *inMemoryFile) Close() error {
	err := f.holeSource.Close()
	f.holeSource = nil
	f.data = nil
	return err
}

func (f *inMemoryFile) GetNextRegionOffset(off int64, regionType filesystem.RegionType) (int64, error) {
	// Files are stored in a byte slice contiguously, so there is no
	// sparseness.
	if off >= int64(len(f.data)) {
		return 0, io.EOF
	}
	switch regionType {
	case filesystem.Data:
		return off, nil
	case filesystem.Hole:
		return int64(len(f.data)), nil
	default:
		panic("Unknown region type")
	}
}

func (f *inMemoryFile) Len() (int64, error) {
	return int64(len(f.data)), nil
}

func (f *inMemoryFile) ReadAt(p []byte, off int64) (int, error) {
	if off >= int64(len(f.data)) {
		return 0, io.EOF
	}
	if n := copy(p, f.data[off:]); n < len(p) {
		return n, io.EOF
	}
	return len(p), nil
}

func (inMemoryFile) Sync() error {
	// Because FilePool does not provide any persistency, there is
	// no need to synchronize any data.
	return nil
}

func (f *inMemoryFile) Truncate(size int64) error {
	if int64(len(f.data)) >= size {
		// Truncate the file.
		f.data = f.data[:size]
	} else {
		// Grow the file.
		f.data = append(f.data, make([]byte, int(size)-len(f.data))...)
	}
	return nil
}

func (f *inMemoryFile) WriteAt(p []byte, off int64) (int, error) {
	// Zero-sized writes should not cause the file to grow.
	if len(p) == 0 {
		return 0, nil
	}

	if size := int(off) + len(p); len(f.data) < size {
		// Grow the file.
		f.data = append(f.data, make([]byte, size-len(f.data))...)
	}
	return copy(f.data[off:], p), nil
}

// InMemoryFilePool is a FilePool that stores all data in memory. It is
// intended for small files, such as named attributes.
var InMemoryFilePool FilePool = inMemoryFilePool{}
