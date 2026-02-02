package log

import (
	"github.com/gclkaze/evacron/pkg/logger"
	stdlog "github.com/gclkaze/evacron/pkg/logger/stdlogger"
	"github.com/magiconair/properties"
)

func CreateLogger(props *properties.Properties) logger.ILogger {
	return stdlog.NewSTDLogger()
}
