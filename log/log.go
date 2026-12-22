package log

var DefaultLogger Logger

type Logger interface {
	Debugf(format string, v ...any)
	Infof(format string, v ...any)
	Warnf(format string, v ...any)
	Errorf(format string, v ...any)
	Fatalf(format string, v ...any)
}

func SetLogger(l Logger) {
	DefaultLogger = l
}

func Debugf(format string, v ...any) {
	if DefaultLogger != nil {
		DefaultLogger.Debugf(format, v...)
	}
}

func Infof(format string, v ...any) {
	if DefaultLogger != nil {
		DefaultLogger.Infof(format, v...)
	}
}

func Warnf(format string, v ...any) {
	if DefaultLogger != nil {
		DefaultLogger.Warnf(format, v...)
	}
}

func Errorf(format string, v ...any) {
	if DefaultLogger != nil {
		DefaultLogger.Errorf(format, v...)
	}
}

func Fatalf(format string, v ...any) {
	if DefaultLogger != nil {
		DefaultLogger.Fatalf(format, v...)
	}
}
