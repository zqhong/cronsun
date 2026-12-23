package web

import "github.com/shunfei/cronsun/conf"

type Configuration struct{}

func (cnf *Configuration) Configuratios(ctx *Context) {
	cfg := conf.Get()
	r := struct {
		Security          *conf.Security `json:"security"`
		Alarm             bool           `json:"alarm"`
		LogExpirationDays int            `json:"log_expiration_days"`
	}{
		Security: cfg.Security,
		Alarm:    cfg.Mail != nil && cfg.Mail.Enable,
	}

	if cfg.Web != nil && cfg.Web.LogCleaner.EveryMinute > 0 {
		r.LogExpirationDays = cfg.Web.LogCleaner.ExpirationDays
	}

	outJSON(ctx.W, r)
}
