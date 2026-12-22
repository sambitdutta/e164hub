package writerutil

import "io"

type FileWriter struct {
	w            io.WriteCloser
	bytesWritten int64
}

func NewFileWriter(w io.WriteCloser) *FileWriter {
	return &FileWriter{
		w: w,
	}
}

func (fw *FileWriter) Close() error {
	return fw.w.Close()
}

func (fw *FileWriter) Write(p []byte) (n int, err error) {
	n, err = fw.w.Write(p)
	if err != nil {
		return 0, err
	}

	fw.bytesWritten += int64(n)

	return
}

func (fw *FileWriter) Size() int64 {
	return fw.bytesWritten
}
