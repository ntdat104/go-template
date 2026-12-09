package logger

import (
	"io"
	"os"
	"strings"

	"github.com/sirupsen/logrus"

	"github.com/ntdat104/go-template/pkg/requestctx"
)

func New(level, format, service, env string) *logrus.Entry {
	return NewWithWriter(os.Stdout, level, format, service, env)
}

func NewWithWriter(w io.Writer, level, format, service, env string) *logrus.Entry {
	l := logrus.New()
	l.SetOutput(w)
	l.SetLevel(parseLevel(level))
	if strings.EqualFold(format, "text") {
		l.SetFormatter(&logrus.TextFormatter{FullTimestamp: true})
	} else {
		l.SetFormatter(&logrus.JSONFormatter{})
	}
	l.AddHook(requestIDHook{})
	return l.WithFields(logrus.Fields{"service": service, "env": env})
}

func Discard() *logrus.Entry {
	l := logrus.New()
	l.SetOutput(io.Discard)
	return logrus.NewEntry(l)
}

func parseLevel(s string) logrus.Level {
	l, err := logrus.ParseLevel(s)
	if err != nil {
		return logrus.InfoLevel
	}
	return l
}

type requestIDHook struct{}

func (requestIDHook) Levels() []logrus.Level { return logrus.AllLevels }

func (requestIDHook) Fire(e *logrus.Entry) error {
	if e.Context == nil {
		return nil
	}
	if id := requestctx.RequestID(e.Context); id != "" {
		e.Data["request_id"] = id
	}
	return nil
}
