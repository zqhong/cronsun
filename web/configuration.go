package web

import "github.com/shunfei/cronsun/conf"

type Configuration struct{}

func (cnf *Configuration) Configuratios(ctx *Context) {
	r := struct {
		Security          *conf.Security `json:"security"`
		Alarm             bool           `json:"alarm"`
		LogExpirationDays int            `json:"log_expiration_days"`
	}{
		Security: conf.Get().Security,
		Alarm:    conf.Get().Mail.Enable,
	}

	if conf.Get().Web.LogCleaner.EveryMinute > 0 {
		r.LogExpirationDays = conf.Get().Web.LogCleaner.ExpirationDays
	}

	outJSON(ctx.W, r)
}
