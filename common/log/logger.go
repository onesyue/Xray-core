package log

import (
	"io"
	"log"
	"os"
	"reflect"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/platform"
)

// Writer is the interface for writing logs.
type Writer interface {
	Write(string) error
	io.Closer
}

// WriterCreator is a function to create LogWriters.
type WriterCreator func() Writer

type generalLogger struct {
	creator WriterCreator

	mu      sync.Mutex
	buffer  chan Message // nil after Close
	running bool
}

type serverityLogger struct {
	inner    Handler
	logLevel Severity
}

// NewLogger returns a generic log handler that can handle all type of messages.
func NewLogger(logWriterCreator WriterCreator) Handler {
	return &generalLogger{
		creator: logWriterCreator,
		buffer:  make(chan Message, 128),
	}
}

func ReplaceWithSeverityLogger(serverity Severity) {
	s := &serverityLogger{
		inner:    NewLogger(CreateStdoutLogWriter()),
		logLevel: serverity,
	}
	RegisterHandler(s)
}

func (l *serverityLogger) Handle(msg Message) {
	switch msg := msg.(type) {
	case *GeneralMessage:
		if msg.Severity <= l.logLevel {
			l.inner.Handle(msg)
		}
	default:
		l.inner.Handle(msg)
	}
}

func (l *serverityLogger) Severity() Severity {
	return l.logLevel
}

func (l *generalLogger) run(buffer <-chan Message) {
	for {
		writer := l.creator()
		if v := reflect.ValueOf(writer); v.Kind() == reflect.Pointer && v.IsNil() {
			writer = nil
		}
		if writer != nil {
			writeLogs(writer, buffer)
		}

		// An enqueue can race idle shutdown, including a slow writer.Close.
		// Check the queue and retire atomically with respect to Handle.
		// If opening failed, wait for another Handle rather than spinning.
		l.mu.Lock()
		if writer == nil || len(buffer) == 0 {
			l.running = false
			l.mu.Unlock()
			return
		}
		l.mu.Unlock()
	}
}

func writeLogs(writer Writer, buffer <-chan Message) {
	defer writer.Close()
	dataWritten := false
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case msg, ok := <-buffer:
			if !ok {
				return
			}
			writer.Write(msg.String() + platform.LineSeparator())
			dataWritten = true
		case <-ticker.C:
			if !dataWritten {
				return
			}
			dataWritten = false
		}
	}
}

func (l *generalLogger) Handle(msg Message) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.buffer == nil || l.creator == nil || msg == nil {
		return
	}
	select {
	case l.buffer <- msg:
	default:
	}

	if !l.running {
		l.running = true
		go l.run(l.buffer)
	}
}

// Close stops accepting messages. The worker drains the queue and closes the
// writer asynchronously so a blocked write cannot stall the caller.
func (l *generalLogger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.buffer != nil {
		close(l.buffer)
		l.buffer = nil
	}
	return nil
}

type consoleLogWriter struct {
	logger *log.Logger
}

func (w *consoleLogWriter) Write(s string) error {
	return w.logger.Output(2, s)
}

func (w *consoleLogWriter) Close() error {
	return nil
}

type fileLogWriter struct {
	file   *os.File
	logger *log.Logger
}

func (w *fileLogWriter) Write(s string) error {
	return w.logger.Output(2, s)
}

func (w *fileLogWriter) Close() error {
	return w.file.Close()
}

// CreateStdoutLogWriter returns a LogWriterCreator that creates LogWriter for stdout.
func CreateStdoutLogWriter() WriterCreator {
	return func() Writer {
		return &consoleLogWriter{
			logger: log.New(os.Stdout, "", log.Ldate|log.Ltime|log.Lmicroseconds),
		}
	}
}

// CreateStderrLogWriter returns a LogWriterCreator that creates LogWriter for stderr.
func CreateStderrLogWriter() WriterCreator {
	return func() Writer {
		return &consoleLogWriter{
			logger: log.New(os.Stderr, "", log.Ldate|log.Ltime|log.Lmicroseconds),
		}
	}
}

// CreateFileLogWriter returns a LogWriterCreator that creates LogWriter for the given file.
func CreateFileLogWriter(path string) (WriterCreator, error) {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	file.Close()
	return func() Writer {
		file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o600)
		if err != nil {
			return nil
		}
		return &fileLogWriter{
			file:   file,
			logger: log.New(file, "", log.Ldate|log.Ltime|log.Lmicroseconds),
		}
	}, nil
}

func init() {
	RegisterHandler(NewLogger(CreateStdoutLogWriter()))
}
