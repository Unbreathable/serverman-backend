package blockbucket

import (
	"io"
	"os"

	"github.com/dgraph-io/badger/v4"
)

type chunkReader struct {
	txn         *badger.Txn
	key         string
	version     int64
	totalChunks int32

	currentChunk int32
	buf          []byte // holds only the current chunk (reused across chunks)
	offset       int
	closed       bool
}

func (r *chunkReader) Read(p []byte) (int, error) {
	if r.closed {
		return 0, os.ErrClosed
	}

	// For something completely empty, just go out immediately
	if r.totalChunks == 0 {
		return 0, io.EOF
	}

	// Read the first chunk if not in there yet
	if r.buf == nil {
		if err := r.readChunkIntoBuf(r.currentChunk); err != nil {
			return 0, err
		}
	}

	written := 0
	for written < len(p) {

		// If we finished reading the last chunk, go onto the next one
		if r.offset == len(r.buf) {
			r.currentChunk++
			if r.currentChunk >= r.totalChunks {
				return written, io.EOF
			}

			if err := r.readChunkIntoBuf(r.currentChunk); err != nil {
				return written, err
			}
			r.offset = 0
		}

		// Write as much bytes from the current chunk as we can into the provided buffer
		writable := min(len(p)-written, len(r.buf)-r.offset)
		copy(p[written:], r.buf[r.offset:r.offset+writable])
		r.offset = r.offset + writable
		written += writable
	}

	return written, nil
}

func (r *chunkReader) readChunkIntoBuf(chunk int32) error {
	val, err := r.txn.Get(chunkKey(r.key, r.version, chunk))
	if err != nil {
		return err
	}

	// Even if r.buf is nil, this will allocate the proper amount (chunkSize)
	dst, err := val.ValueCopy(r.buf)
	if err == nil {
		// We only write back here, if there is an error r.buf would otherwise be overwritten with a bad value
		r.buf = dst
	}
	return err
}

func (r *chunkReader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.buf = nil
	r.txn.Discard()
	return nil
}
