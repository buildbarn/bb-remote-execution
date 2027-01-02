package pool

import (
	"github.com/buildbarn/bb-storage/pkg/filesystem"
)

// FilePool is an allocator for temporary files. Files are created by
// calling NewFile(). They are automatically removed by calling Close().
//
// File handles returned by NewFile() are not thread-safe. Additional
// locking needs to be done at higher levels to permit safe concurrent
// access.
//
// NewFile() takes ownership of the provided HoleSource. It gets closed
// when NewFile() fails, or no later than when the file is closed.
type FilePool interface {
	NewFile(holeSource HoleSource, size uint64) (filesystem.FileReadWriter, error)
}
